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
	scope            schema.Scope
	runsCreateModify bool
	runsDelete       bool
	stampsObject     bool
}

var routePolicies = [...]routePolicy{
	RouteSynced:   {scope: schema.ScopeSynced, runsCreateModify: true, runsDelete: true, stampsObject: true},
	RouteLocal:    {scope: schema.ScopeLocal, runsCreateModify: false, runsDelete: true, stampsObject: false},
	RouteInjected: {scope: schema.ScopeAccount, runsCreateModify: false, runsDelete: true, stampsObject: false},
}

// Scope returns the field scope admissible on this route, or an unmatchable Scope for unknown routes.
func (r WriteRoute) Scope() schema.Scope {
	if int(r) >= len(routePolicies) {
		return schema.Scope(255)
	}
	return routePolicies[r].scope
}

// RunsCreateModify reports whether BeforeCreate and BeforeModify handler hooks run on this route.
func (r WriteRoute) RunsCreateModify() bool {
	return int(r) < len(routePolicies) && routePolicies[r].runsCreateModify
}

// RunsDelete reports whether BeforeDelete handler hooks run on this route.
func (r WriteRoute) RunsDelete() bool {
	return int(r) < len(routePolicies) && routePolicies[r].runsDelete
}

// StampsObject reports whether ObjectStampers run on this route.
func (r WriteRoute) StampsObject() bool {
	return int(r) < len(routePolicies) && routePolicies[r].stampsObject
}

// IsSynced reports whether the route is the synced DAG path.
func (r WriteRoute) IsSynced() bool { return r == RouteSynced }

// ResolveRoute validates and returns ch.Route.
func (ch *Change) ResolveRoute() (WriteRoute, error) {
	if ch == nil {
		return RouteSynced, nil
	}
	if int(ch.Route) >= len(routePolicies) {
		return 0, errors.Join(ErrValidation, errors.New("crdt: invalid WriteRoute"))
	}
	return ch.Route, nil
}

// IsSynced reports whether ch arrived on the synced DAG route.
func (ch *Change) IsSynced() bool {
	r, err := ch.ResolveRoute()
	return err == nil && r.IsSynced()
}
