package crdt

import (
	"errors"

	"github.com/anyproto/any-sync-sdk/internal/schema"
)

// WriteRoute identifies the apply channel a Change arrived on.
type WriteRoute uint8

const (
	// RouteSynced is the standard any-sync DAG write route.
	RouteSynced WriteRoute = iota
	// RouteLocal is the device-local materialization route (Object.LocalSet).
	RouteLocal
	// RouteInjected is the account-mirror materialization route (Object.InjectedSet).
	RouteInjected
)

type routePolicy struct {
	scope        schema.Scope
	runsHandlers bool
	stampsObject bool
}

var routePolicies = [...]routePolicy{
	RouteSynced:   {scope: schema.ScopeSynced, runsHandlers: true, stampsObject: true},
	RouteLocal:    {scope: schema.ScopeLocal, runsHandlers: false, stampsObject: false},
	RouteInjected: {scope: schema.ScopeAccount, runsHandlers: false, stampsObject: false},
}

// Scope returns the field scope admissible on this route.
func (r WriteRoute) Scope() schema.Scope {
	if int(r) >= len(routePolicies) {
		return schema.ScopeSynced
	}
	return routePolicies[r].scope
}

// RunsHandlers reports whether dataset handlers run on this route.
func (r WriteRoute) RunsHandlers() bool {
	return int(r) < len(routePolicies) && routePolicies[r].runsHandlers
}

// StampsObject reports whether ObjectStampers run on this route.
func (r WriteRoute) StampsObject() bool {
	return int(r) < len(routePolicies) && routePolicies[r].stampsObject
}

// IsSynced reports whether the route is the synced DAG path.
func (r WriteRoute) IsSynced() bool { return r == RouteSynced }

// ResolveRoute determines the Change's WriteRoute, rejecting conflicting or unknown flags.
func (ch *Change) ResolveRoute() (WriteRoute, error) {
	if ch == nil {
		return RouteSynced, nil
	}
	if int(ch.Route) >= len(routePolicies) {
		return 0, errors.Join(ErrValidation, errors.New("crdt: invalid WriteRoute"))
	}
	isLocal := ch.Route == RouteLocal || ch.Local
	isInjected := ch.Route == RouteInjected || ch.Injected
	if isLocal && isInjected {
		return 0, errors.Join(ErrValidation, errors.New("crdt: Local and Injected are mutually exclusive"))
	}
	if isLocal {
		return RouteLocal, nil
	}
	if isInjected {
		return RouteInjected, nil
	}
	return RouteSynced, nil
}

// IsSynced reports whether ch arrived on the synced DAG route.
func (ch *Change) IsSynced() bool {
	r, err := ch.ResolveRoute()
	return err == nil && r.IsSynced()
}
