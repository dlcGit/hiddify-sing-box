package outbound

import (
	"context"
	"github.com/sagernet/sing-box/option"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/hiddify/sunset" //H
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/service"
)

var _ adapter.OutboundManager = (*Manager)(nil)

type Manager struct {
	mutation         sync.Mutex
	lifecycle        *adapter.LifecycleGroup
	stage            adapter.StartStage
	referenceTracker adapter.DomainResolverReferenceTracker

	registry           adapter.OutboundRegistry
	endpoint           adapter.EndpointManager
	defaultTag         string
	access             sync.RWMutex
	outbounds          []adapter.Outbound
	outboundByTag      map[string]adapter.Outbound
	defaultOutbound    adapter.Outbound
	compatibleOutbound adapter.Outbound
	sortedOutbounds    []adapter.Outbound
	sortedStale        bool           // H: an outbound was added or removed after Initialize, before the start
	scope              *adapter.Scope // H: where outbounds created by hot reload are started
	started            bool

	insecure map[string]string          // H: why each outbound is not secure (option.InsecureReason)
	sunsets  map[string]*sunset.Subject // H: the compatibility paths each outbound may take
	servers  map[string]string          // H: the server each outbound connects to (option.ServerAddress)
}

func NewManager(registry adapter.OutboundRegistry, endpoint adapter.EndpointManager, defaultTag string) *Manager {
	return &Manager{
		registry:      registry,
		endpoint:      endpoint,
		defaultTag:    defaultTag,
		outboundByTag: make(map[string]adapter.Outbound),
		insecure:      make(map[string]string),          //H
		sunsets:       make(map[string]*sunset.Subject), //H
		servers:       make(map[string]string),          //H
	}
}

func (m *Manager) RegisterCompatible(outbound adapter.Outbound) {
	m.access.Lock()
	m.compatibleOutbound = outbound
	m.access.Unlock()
}

func (m *Manager) Initialize(defaultOutboundFallback func() (adapter.Outbound, error)) error {
	m.access.Lock()
	if m.defaultTag != "" && m.defaultOutbound == nil {
		if defaultOutbound, loaded := m.outboundByTag[m.defaultTag]; loaded {
			m.defaultOutbound = defaultOutbound
		} else if defaultEndpoint, loaded := m.endpoint.Get(m.defaultTag); loaded {
			m.defaultOutbound = defaultEndpoint
		} else if m.defaultTag == "Compatible" && m.compatibleOutbound != nil {
			m.defaultOutbound = m.compatibleOutbound
		} else {
			m.access.Unlock()
			return E.New("default outbound not found: ", m.defaultTag)
		}
	}
	if m.defaultOutbound == nil {
		directOutbound, err := defaultOutboundFallback()
		if err != nil {
			m.access.Unlock()
			return E.Cause(err, "create direct outbound for fallback")
		}
		m.outbounds = append(m.outbounds, directOutbound)
		m.outboundByTag[directOutbound.Tag()] = directOutbound
		m.defaultOutbound = directOutbound
	}
	m.access.Unlock()
	_, err := sortOutbounds(m.collectOutboundsForSort())
	return err
}

func (m *Manager) collectOutboundsForSort() []adapter.Outbound {
	m.access.RLock()
	outbounds := append([]adapter.Outbound(nil), m.outbounds...)
	compatible := m.compatibleOutbound
	_, hasCompatibleOutbound := m.outboundByTag["Compatible"]
	m.access.RUnlock()
	endpoints := m.endpoint.Endpoints()
	hasCompatibleEndpoint := false
	for _, ep := range endpoints {
		if ep.Tag() == "Compatible" {
			hasCompatibleEndpoint = true
			break
		}
	}
	combined := slices.Concat(outbounds, common.Map(endpoints, func(it adapter.Endpoint) adapter.Outbound { return it }))
	if compatible != nil && !hasCompatibleOutbound && !hasCompatibleEndpoint {
		combined = append(combined, compatible)
	}
	return combined
}

func (m *Manager) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	m.mutation.Lock()
	defer m.mutation.Unlock()
	m.stage = stage
	if stage == adapter.StartStateInitialize {
		m.scope = scope //H
		m.lifecycle = adapter.NewLifecycleGroup(scope)
		m.referenceTracker = service.FromContext[adapter.DomainResolverReferenceTracker](scope.Context())
	}
	sortedOutbounds, err := sortOutbounds(m.collectOutboundsForSort())
	if err != nil {
		return err
	}
	for _, outbound := range sortedOutbounds {
		if endpoint, isEndpoint := outbound.(adapter.Endpoint); isEndpoint {
			if stage == adapter.StartStateStart {
				err := m.endpoint.StartEndpoint(endpoint)
				if err != nil {
					return err
				}
			}
			continue
		}
		lifecycle, isLifecycle := adapter.AsLifecycle(outbound) // H: also closes outbounds that only have Close
		if !isLifecycle {
			continue
		}
		name := "outbound/" + outbound.Type() + "[" + outbound.Tag() + "]"
		err = m.lifecycle.Start(name, lifecycle, stage)
		if err != nil {
			return err
		}
	}
	if stage == adapter.StartStateStarted { //H
		m.access.Lock()
		m.started = true
		m.sortedOutbounds = nil // H: only the start needs the order; kept, it would hold what a hot reload removes
		m.sortedStale = true    // H: and a start after this one sorts again
		m.access.Unlock()
	}
	return nil
}

func sortOutbounds(outbounds []adapter.Outbound) ([]adapter.Outbound, error) {
	sortedOutbounds := make([]adapter.Outbound, 0, len(outbounds))
	sorted := make(map[string]bool)
	for {
		canContinue := false
	sortOne:
		for _, outboundToSort := range outbounds {
			outboundTag := outboundToSort.Tag()
			if sorted[outboundTag] {
				continue
			}
			dependencies := outboundToSort.Dependencies()
			for _, dependency := range dependencies {
				if !sorted[dependency] {
					continue sortOne
				}
			}
			sorted[outboundTag] = true
			canContinue = true
			sortedOutbounds = append(sortedOutbounds, outboundToSort)
		}
		if len(sorted) == len(outbounds) {
			break
		}
		if canContinue {
			continue
		}
		currentOutbound := common.Find(outbounds, func(it adapter.Outbound) bool {
			return !sorted[it.Tag()]
		})
		var lintOutbound func(oTree []string, oCurrent adapter.Outbound) error
		lintOutbound = func(oTree []string, oCurrent adapter.Outbound) error {
			problemOutboundTag := common.Find(oCurrent.Dependencies(), func(it string) bool {
				return !sorted[it]
			})
			if common.Contains(oTree, problemOutboundTag) {
				return E.New("circular outbound dependency: ", strings.Join(oTree, " -> "), " -> ", problemOutboundTag)
			}
			problemOutbound := common.Find(outbounds, func(it adapter.Outbound) bool {
				return it.Tag() == problemOutboundTag
			})
			if problemOutbound == nil {
				return E.New("dependency[", problemOutboundTag, "] not found for outbound[", oCurrent.Tag(), "]")
			}
			return lintOutbound(append(oTree, problemOutboundTag), problemOutbound)
		}
		return nil, lintOutbound([]string{currentOutbound.Tag()}, currentOutbound)
	}
	return sortedOutbounds, nil
}

func (m *Manager) Outbounds() []adapter.Outbound {
	m.access.RLock()
	defer m.access.RUnlock()
	return append([]adapter.Outbound(nil), m.outbounds...)
}

func (m *Manager) Outbound(tag string) (adapter.Outbound, bool) {
	m.access.RLock()
	outbound, found := m.outboundByTag[tag]
	compatible := m.compatibleOutbound
	m.access.RUnlock()
	if found {
		return outbound, true
	}
	if endpoint, loaded := m.endpoint.Get(tag); loaded {
		return endpoint, true
	}
	if tag == "Compatible" && compatible != nil {
		return compatible, true
	}
	return nil, false
}

func (m *Manager) Default() adapter.Outbound {
	m.access.RLock()
	defer m.access.RUnlock()
	return m.defaultOutbound
}

func (m *Manager) Remove(tag string) error {
	return m.remove(tag, false)
}

// RemoveForReload removes an outbound even while others still depend on it; used by hot reload,
// which recreates those dependents in the same reload. //H
func (m *Manager) RemoveForReload(tag string) error {
	return m.remove(tag, true)
}

func (m *Manager) remove(tag string, ignoreDependents bool) error {
	m.mutation.Lock()
	defer m.mutation.Unlock()
	m.access.Lock()
	outbound, found := m.outboundByTag[tag]
	if !found {
		m.access.Unlock()
		return nil
	}
	if !ignoreDependents {
		dependBy := m.dependents(tag)
		if len(dependBy) > 0 {
			m.access.Unlock()
			return E.New("outbound[", tag, "] is depended by ", strings.Join(dependBy, ", "))
		}
	}
	delete(m.outboundByTag, tag)
	delete(m.insecure, tag) //H
	delete(m.sunsets, tag)  //H
	delete(m.servers, tag)  //H
	index := slices.Index(m.outbounds, outbound)
	if index == -1 {
		panic("invalid outbound index")
	}
	m.outbounds = slices.Delete(slices.Clone(m.outbounds), index, index+1) // H: never change a slice already handed out
	if m.defaultOutbound == outbound {
		if len(m.outbounds) > 0 {
			m.defaultOutbound = m.outbounds[0]
		} else {
			m.defaultOutbound = nil
		}
	}
	started := m.started
	m.sortedStale = m.sortedStale || !started //H
	m.access.Unlock()
	if m.referenceTracker != nil {
		m.referenceTracker.RemoveDomainResolvers(tag, false)
	}
	if lifecycle, ok := adapter.AsLifecycle(outbound); ok && m.lifecycle != nil {
		return m.lifecycle.Remove(lifecycle)
	}
	if started {
		return adapter.CloseLate(m.scope, outbound)
	}
	return nil
}

// dependents lists the outbounds and endpoints that depend on tag. Call with access held.
func (m *Manager) dependents(tag string) []string {
	var dependBy []string
	for _, outbound := range m.outbounds {
		if common.Contains(outbound.Dependencies(), tag) {
			dependBy = append(dependBy, outbound.Tag())
		}
	}
	for _, endpoint := range m.endpoint.Endpoints() {
		if common.Contains(endpoint.Dependencies(), tag) {
			dependBy = append(dependBy, endpoint.Tag())
		}
	}
	return dependBy
}

func (m *Manager) Create(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, inboundType string, options any) error {
	if tag == "" {
		return os.ErrInvalid
	}
	option.MigrateTLSFragment(options)                  //H: a tls_fragment in the tls block applies like the dialer's
	sunsetSubject := sunset.NewSubject()                //H
	ctx = sunset.ContextWithSubject(ctx, sunsetSubject) //H
	outbound, err := m.registry.CreateOutbound(ctx, router, logger, tag, inboundType, options)
	if err != nil {
		return err
	}
	m.access.Lock()
	started := m.started
	m.access.Unlock()
	if started { // H: hot reload; started outside the lock, as starting may look up other outbounds
		err = adapter.StartLate(m.scope, "outbound/"+outbound.Type()+"["+outbound.Tag()+"]", outbound)
		if err != nil {
			return err
		}
	}
	m.access.Lock()
	existsOutbound, replaced := m.outboundByTag[tag]
	if replaced && !started {
		m.access.Unlock()
		return E.New("duplicate outbound tag: ", tag)
	}
	if replaced {
		existsIndex := slices.Index(m.outbounds, existsOutbound)
		if existsIndex == -1 {
			panic("invalid outbound index")
		}
		// H: the replacement takes the old one's place (callers rely on the order, e.g. the main group
		// comes first); a copy, so a slice already handed out never changes
		m.outbounds = slices.Clone(m.outbounds)
		m.outbounds[existsIndex] = outbound
	} else {
		m.outbounds = append(m.outbounds, outbound)
	}
	m.outboundByTag[tag] = outbound
	m.insecure[tag] = option.InsecureReason(options) //H
	m.sunsets[tag] = sunsetSubject                   //H
	m.servers[tag] = option.ServerAddress(options)   //H
	m.sortedStale = m.sortedStale || !started        //H
	if tag == m.defaultTag || (m.defaultTag == "" && m.defaultOutbound == nil) || m.defaultOutbound == existsOutbound && replaced {
		m.defaultOutbound = outbound
	}
	m.access.Unlock()
	if replaced {
		err = adapter.CloseLate(m.scope, existsOutbound)
		if err != nil {
			return E.Cause(err, "close outbound/", existsOutbound.Type(), "[", existsOutbound.Tag(), "]")
		}
	}
	return nil
}

// SetDefaultTag changes the default outbound (route.final); used by hot reload. //H
func (m *Manager) SetDefaultTag(tag string) error {
	m.access.Lock()
	m.defaultTag = tag
	if tag == "" {
		m.access.Unlock()
		return nil
	}
	outbound, loaded := m.outboundByTag[tag]
	m.access.Unlock()
	if !loaded {
		endpoint, endpointLoaded := m.endpoint.Get(tag)
		if !endpointLoaded {
			return E.New("default outbound not found: ", tag)
		}
		outbound = endpoint
	}
	m.access.Lock()
	m.defaultOutbound = outbound
	m.access.Unlock()
	return nil
}

// Replace prepares a provider node before publishing it. Static Create retains
// its duplicate-tag validation.
func (m *Manager) Replace(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) error {
	m.mutation.Lock()
	defer m.mutation.Unlock()
	node, err := m.registry.CreateOutbound(ctx, router, logger, tag, outboundType, options)
	if err != nil {
		return err
	}
	if lifecycle, ok := node.(adapter.Lifecycle); ok && m.lifecycle != nil {
		for _, stage := range adapter.ListStartStages {
			if stage > m.stage {
				break
			}
			if err = m.lifecycle.Start("outbound/"+node.Type()+"["+tag+"]", lifecycle, stage); err != nil {
				return E.Errors(err, m.lifecycle.Remove(lifecycle))
			}
		}
	}
	m.access.Lock()
	old := m.outboundByTag[tag]
	m.outbounds = slices.Clone(m.outbounds)
	if old == nil {
		m.outbounds = append(m.outbounds, node)
	} else {
		for i, item := range m.outbounds {
			if item == old {
				m.outbounds[i] = node
				break
			}
		}
	}
	m.outboundByTag[tag] = node
	m.insecure[tag] = option.InsecureReason(options) //H
	m.servers[tag] = option.ServerAddress(options)   //H
	if m.defaultOutbound == old && old != nil {
		m.defaultOutbound = node
	}
	m.access.Unlock()
	if m.referenceTracker == nil {
		m.referenceTracker = service.FromContext[adapter.DomainResolverReferenceTracker](ctx)
	}
	if m.referenceTracker != nil {
		m.referenceTracker.UpdateDomainResolvers(tag, false, options)
	}
	if lifecycle, ok := old.(adapter.Lifecycle); ok && m.lifecycle != nil {
		if closeErr := m.lifecycle.Remove(lifecycle); closeErr != nil {
			logger.Error(closeErr, "close replaced outbound ", tag)
		}
	}
	return nil
}
