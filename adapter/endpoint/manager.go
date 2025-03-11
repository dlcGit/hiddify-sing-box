package endpoint

import (
	"context"
	"os"
	"slices"
	"sync"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option" //H
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/service"
)

var _ adapter.EndpointManager = (*Manager)(nil)

type Manager struct {
	mutation         sync.Mutex
	lifecycle        *adapter.LifecycleGroup
	stage            adapter.StartStage
	referenceTracker adapter.DomainResolverReferenceTracker

	registry      adapter.EndpointRegistry
	access        sync.Mutex
	scope         *adapter.Scope
	started       bool // H: components created from now on are started right away (hot reload)
	endpoints     []adapter.Endpoint
	endpointByTag map[string]adapter.Endpoint
	insecure      map[string]string // H: why each endpoint is not secure (option.InsecureReason)
	servers       map[string]string // H: the server each endpoint connects to (option.ServerAddress)
}

func NewManager(registry adapter.EndpointRegistry) *Manager {
	return &Manager{
		registry:      registry,
		endpointByTag: make(map[string]adapter.Endpoint),
		insecure:      make(map[string]string), //H
		servers:       make(map[string]string), //H
	}
}

func (m *Manager) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	m.mutation.Lock()
	defer m.mutation.Unlock()
	m.stage = stage
	if stage == adapter.StartStateInitialize {
		m.scope = scope
		m.lifecycle = adapter.NewLifecycleGroup(scope)
		m.referenceTracker = service.FromContext[adapter.DomainResolverReferenceTracker](scope.Context())
	}
	m.access.Lock()
	endpoints := append([]adapter.Endpoint(nil), m.endpoints...)
	m.access.Unlock()
	if stage == adapter.StartStateStart {
		return nil
	}
	for _, endpoint := range endpoints {
		name := "endpoint/" + endpoint.Type() + "[" + endpoint.Tag() + "]"
		err := m.lifecycle.Start(name, endpoint, stage)
		if err != nil {
			return err
		}
	}
	if stage == adapter.StartStateStarted {
		m.started = true
	}
	return nil
}

func (m *Manager) StartEndpoint(endpoint adapter.Endpoint) error {
	return m.lifecycle.Start("endpoint/"+endpoint.Type()+"["+endpoint.Tag()+"]", endpoint, adapter.StartStateStart)
}

func (m *Manager) Endpoints() []adapter.Endpoint {
	m.access.Lock()
	defer m.access.Unlock()
	return append([]adapter.Endpoint(nil), m.endpoints...)
}

func (m *Manager) Get(tag string) (adapter.Endpoint, bool) {
	m.access.Lock()
	defer m.access.Unlock()
	endpoint, found := m.endpointByTag[tag]
	return endpoint, found
}

// Remove removes and closes an endpoint; used by hot reload and providers. //H
func (m *Manager) Remove(tag string) error {
	m.mutation.Lock()
	defer m.mutation.Unlock()
	m.access.Lock()
	endpoint, found := m.endpointByTag[tag]
	if !found {
		m.access.Unlock()
		return nil
	}
	delete(m.endpointByTag, tag)
	delete(m.insecure, tag) //H
	delete(m.servers, tag)  //H
	index := slices.Index(m.endpoints, endpoint)
	if index == -1 {
		panic("invalid endpoint index")
	}
	m.endpoints = slices.Delete(slices.Clone(m.endpoints), index, index+1) // H: never change a slice already handed out
	started := m.started
	m.access.Unlock()
	if m.referenceTracker != nil {
		m.referenceTracker.RemoveDomainResolvers(tag, true)
	}
	if m.lifecycle != nil {
		return m.lifecycle.Remove(endpoint)
	}
	if started {
		return adapter.CloseLate(m.scope, endpoint)
	}
	return nil
}

func (m *Manager) Create(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) error {
	endpoint, err := m.registry.Create(ctx, router, logger, tag, outboundType, options)
	if err != nil {
		return err
	}
	m.access.Lock()
	started := m.started
	m.access.Unlock()
	if started { // H: hot reload; started outside the lock, as starting may look up other endpoints
		err = adapter.StartLate(m.scope, "endpoint/"+endpoint.Type()+"["+endpoint.Tag()+"]", endpoint)
		if err != nil {
			return err
		}
	}
	m.access.Lock()
	existsEndpoint, replaced := m.endpointByTag[tag]
	if replaced && !started {
		m.access.Unlock()
		return E.New("duplicate endpoint tag: ", tag)
	}
	if replaced {
		existsIndex := slices.Index(m.endpoints, existsEndpoint)
		if existsIndex == -1 {
			panic("invalid endpoint index")
		}
		// H: the replacement takes the old one's place (callers rely on the order, e.g. the main group
		// comes first); a copy, so a slice already handed out never changes
		m.endpoints = slices.Clone(m.endpoints)
		m.endpoints[existsIndex] = endpoint
	} else {
		m.endpoints = append(m.endpoints, endpoint)
	}
	m.endpointByTag[tag] = endpoint
	m.insecure[tag] = option.InsecureReason(options) //H
	m.servers[tag] = option.ServerAddress(options)   //H
	m.access.Unlock()
	if replaced {
		err = adapter.CloseLate(m.scope, existsEndpoint)
		if err != nil {
			return E.Cause(err, "close endpoint/", existsEndpoint.Type(), "[", existsEndpoint.Tag(), "]")
		}
	}
	return nil
}

func (m *Manager) Replace(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, endpointType string, options any) error {
	m.mutation.Lock()
	defer m.mutation.Unlock()
	node, err := m.registry.Create(ctx, router, logger, tag, endpointType, options)
	if err != nil {
		return err
	}
	if m.lifecycle != nil {
		for _, stage := range adapter.ListStartStages {
			// Providers start after the outbound manager has started endpoints, even
			// though the endpoint manager's own start stage runs later.
			last := m.stage
			if last < adapter.StartStateStart {
				last = adapter.StartStateStart
			}
			if stage > last {
				break
			}
			if err = m.lifecycle.Start("endpoint/"+node.Type()+"["+tag+"]", node, stage); err != nil {
				return E.Errors(err, m.lifecycle.Remove(node))
			}
		}
	}
	m.access.Lock()
	old := m.endpointByTag[tag]
	m.endpoints = slices.Clone(m.endpoints)
	if old == nil {
		m.endpoints = append(m.endpoints, node)
	} else {
		for i, item := range m.endpoints {
			if item == old {
				m.endpoints[i] = node
				break
			}
		}
	}
	m.endpointByTag[tag] = node
	m.insecure[tag] = option.InsecureReason(options) //H
	m.servers[tag] = option.ServerAddress(options)   //H
	m.access.Unlock()
	if m.referenceTracker == nil {
		m.referenceTracker = service.FromContext[adapter.DomainResolverReferenceTracker](ctx)
	}
	if m.referenceTracker != nil {
		m.referenceTracker.UpdateDomainResolvers(tag, true, options)
	}
	if old != nil && m.lifecycle != nil {
		if closeErr := m.lifecycle.Remove(old); closeErr != nil {
			logger.Error(closeErr, "close replaced endpoint ", tag)
		}
	}
	return nil
}
