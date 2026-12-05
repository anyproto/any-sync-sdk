package spaceobjects

import (
	"errors"
	"fmt"
	"strings"

	"github.com/anyproto/any-sync-sdk/handler"
	"github.com/anyproto/any-sync-sdk/internal/schema"
	"github.com/anyproto/any-sync-sdk/internal/types"
	anytype "github.com/anyproto/any-sync-sdk/internal/types/any"
	collectiontype "github.com/anyproto/any-sync-sdk/internal/types/collection"
	"github.com/anyproto/any-sync-sdk/internal/types/spaceindex"
	"github.com/anyproto/any-sync-sdk/internal/types/template"
	typetype "github.com/anyproto/any-sync-sdk/internal/types/type"
)

// buildStaticSchema assembles the registry's static overlay: the
// schema for types whose definitions don't live in a per-type-object
// `properties` collection — the built-in `any` / `spaceIndex` /
// `type` tables and every registered external type's declared
// Properties. User types are absent (resolved from their defs
// collection at lookup).
//
// Modules contribute their objects-row namespace the same way, keyed by
// module name.
//
// Returns typeId → propId → PropInfo. Safe with nil/empty extTypes.
func buildStaticSchema(extTypes []handler.Type, extCollections []handler.Collection, modules []handler.Module) map[string]map[string]types.PropInfo {
	static := make(map[string]map[string]types.PropInfo, 4+len(extTypes)+len(extCollections)+len(modules))
	for _, m := range modules {
		props := make(map[string]types.PropInfo, len(m.Properties))
		for _, p := range m.Properties {
			props[p.Id] = types.PropInfo{Id: p.Id, Name: p.Name, Kind: propertyKindToSchema(p.Kind), Scope: p.Scope}
		}
		static[m.Name] = props
	}

	anyProps := make(map[string]types.PropInfo, len(anytype.Properties))
	for _, p := range anytype.Properties {
		anyProps[p.Id] = types.PropInfo{Id: p.Id, Name: p.Name, Kind: p.Kind, Scope: p.Scope}
	}
	static[anytype.TypeId] = anyProps

	siProps := make(map[string]types.PropInfo, len(spaceindex.Properties))
	for _, p := range spaceindex.Properties {
		siProps[p.Id] = types.PropInfo{Id: p.Id, Name: p.Name, Kind: p.Kind, Scope: p.Scope}
	}
	static[spaceindex.TypeId] = siProps

	// The meta-type's namespace. Without this entry every type Create
	// fails: the `type.xkey` write resolves no type in the registry
	// and PreValidate rejects the whole change.
	mtProps := make(map[string]types.PropInfo, len(typetype.Properties))
	for _, p := range typetype.Properties {
		mtProps[p.Id] = types.PropInfo{Id: p.Id, Name: p.Name, Kind: p.Kind, Scope: p.Scope}
	}
	static[typetype.TypeId] = mtProps

	// The meta-collection's namespace, for the same reason.
	mcProps := make(map[string]types.PropInfo, len(collectiontype.Properties))
	for _, p := range collectiontype.Properties {
		mcProps[p.Id] = types.PropInfo{Id: p.Id, Name: p.Name, Kind: p.Kind, Scope: p.Scope}
	}
	static[collectiontype.TypeId] = mcProps

	for _, c := range extCollections {
		props := make(map[string]types.PropInfo, len(c.Properties))
		for _, p := range c.Properties {
			props[p.Id] = types.PropInfo{Id: p.Id, Name: p.Name, Kind: propertyKindToSchema(p.Kind), Scope: p.Scope}
		}
		static[c.Id] = props
	}

	for _, t := range extTypes {
		if len(t.Properties) == 0 {
			// A registered type that contributes no `objects`-namespace
			// values (owns only separate datasets). Record it as known
			// with an empty prop set so writes under its namespace fail
			// with unknown_property rather than type_unknown.
			static[t.Id] = map[string]types.PropInfo{}
			continue
		}
		props := make(map[string]types.PropInfo, len(t.Properties))
		for _, p := range t.Properties {
			props[p.Id] = types.PropInfo{Id: p.Id, Name: p.Name, Kind: propertyKindToSchema(p.Kind), Scope: p.Scope}
		}
		static[t.Id] = props
	}
	return static
}

// propertyKindToSchema maps the public handler.PropertyKind enum to
// the internal schema.Kind. Returns KindUnknown for the zero value —
// ValidateExternalTypes rejects that up front, so it never reaches a
// live overlay.
func propertyKindToSchema(k handler.PropertyKind) schema.Kind {
	switch k {
	case handler.PropertyKindString:
		return schema.KindString
	case handler.PropertyKindNumber:
		return schema.KindNumber
	case handler.PropertyKindBoolean:
		return schema.KindBoolean
	case handler.PropertyKindNull:
		return schema.KindNull
	case handler.PropertyKindArray:
		return schema.KindArray
	case handler.PropertyKindObject:
		return schema.KindObject
	case handler.PropertyKindDatetime:
		return schema.KindDatetime
	}
	return schema.KindUnknown
}

// ReservedTypeIds are the synthetic built-ins: they own a namespace in
// the static schema and a row in Types().List, so a caller-registered
// type may not claim one.
var ReservedTypeIds = map[string]struct{}{
	anytype.TypeId:        {},
	spaceindex.TypeId:     {},
	typetype.TypeId:       {},
	collectiontype.TypeId: {},
}

// BuiltInCollections are the collections the SDK registers itself, in
// listing order, ahead of the consumer's: the template marker. A
// consumer declaration under one of their ids is refused at Open.
func BuiltInCollections() []handler.Collection {
	return []handler.Collection{template.Collection()}
}

// withBuiltInCollections is the registered set a store serves: the
// SDK's own first, then the consumer's.
func withBuiltInCollections(ext []handler.Collection) []handler.Collection {
	builtIn := BuiltInCollections()
	out := make([]handler.Collection, 0, len(builtIn)+len(ext))
	out = append(out, builtIn...)
	return append(out, ext...)
}

// isBuiltInCollectionId reports whether id names a collection the SDK
// registers itself.
func isBuiltInCollectionId(id string) bool {
	for _, c := range BuiltInCollections() {
		if c.Id == id {
			return true
		}
	}
	return false
}

// ValidateExternalCollections checks the caller-supplied collections:
// non-empty unique ids, disjoint from the registered types and the
// reserved ids, and well-formed property declarations. Called once at
// sdk.Open after ValidateExternalTypes.
func ValidateExternalCollections(extTypes []handler.Type, extCollections []handler.Collection, modules []handler.Module) error {
	typeIds := make(map[string]struct{}, len(extTypes))
	for _, t := range extTypes {
		typeIds[t.Id] = struct{}{}
	}
	moduleNames := map[string]struct{}{types.RecordsModule: {}}
	for _, m := range modules {
		moduleNames[m.Name] = struct{}{}
	}
	seen := make(map[string]struct{}, len(extCollections))
	for i, c := range extCollections {
		if c.Id == "" {
			return fmt.Errorf("spaceobjects: collection[%d]: empty Id", i)
		}
		if _, dup := seen[c.Id]; dup {
			return fmt.Errorf("spaceobjects: collection[%d]: duplicate collection Id %q", i, c.Id)
		}
		if _, reserved := ReservedTypeIds[c.Id]; reserved {
			return fmt.Errorf("spaceobjects: collection[%d]: Id %q is reserved for a built-in", i, c.Id)
		}
		if isBuiltInCollectionId(c.Id) {
			return fmt.Errorf("spaceobjects: collection[%d]: Id %q is a built-in collection", i, c.Id)
		}
		if c.Id == typetype.MetaTypeMarker || c.Id == collectiontype.MetaMarker {
			return fmt.Errorf("spaceobjects: collection[%d]: Id %q is a reserved marker", i, c.Id)
		}
		if _, isType := typeIds[c.Id]; isType {
			return fmt.Errorf("spaceobjects: collection[%d]: Id %q is also a registered type", i, c.Id)
		}
		if _, isModule := moduleNames[c.Id]; isModule {
			// Modules own an objects-row namespace under their name;
			// a collection under the same id would shadow it.
			return fmt.Errorf("spaceobjects: collection[%d]: Id %q is also a module name", i, c.Id)
		}
		seen[c.Id] = struct{}{}
		if err := validatePropertyDecls(c.Id, c.Properties); err != nil {
			return fmt.Errorf("spaceobjects: collection[%d]: %w", i, err)
		}
	}
	return nil
}

// ValidateExternalTypes checks the caller-supplied catalog against
// the built-in dataset names, against each other, and for internal
// well-formedness. Returns the first error encountered. Called once
// at sdk.Open before any Store is constructed.
func ValidateExternalTypes(extTypes []handler.Type) error {
	seenTypeIds := make(map[string]struct{}, len(extTypes))
	seenDatasets := make(map[string]struct{}, len(extTypes))
	for i, t := range extTypes {
		if t.Id == "" {
			return fmt.Errorf("spaceobjects: type[%d]: empty Id", i)
		}
		if _, dup := seenTypeIds[t.Id]; dup {
			return fmt.Errorf("spaceobjects: type[%d]: duplicate type Id %q", i, t.Id)
		}
		if _, reserved := ReservedTypeIds[t.Id]; reserved {
			// buildStaticSchema writes the built-in tables first and the
			// ext-type loop REPLACES by id, so a registration under a
			// built-in id silently takes over its namespace — for `type`
			// that breaks every Types().Create carrying an XKey. Fail at
			// boot instead.
			return fmt.Errorf("spaceobjects: type[%d]: Id %q is reserved for a built-in type", i, t.Id)
		}
		if isBuiltInCollectionId(t.Id) {
			return fmt.Errorf("spaceobjects: type[%d]: Id %q is a built-in collection", i, t.Id)
		}
		seenTypeIds[t.Id] = struct{}{}
		// A type may own datasets, properties, both, or neither (a pure
		// declaration / tag). Only a non-empty Id is required.
		for j, d := range t.Datasets {
			if d.Handler == nil {
				// No bespoke handler: the dataset gets the generic
				// schema handler, which requires a declared schema and a
				// well-formed behavioral declaration.
				if len(d.Schema.Fields) == 0 && !d.Schema.Dynamic {
					return fmt.Errorf("spaceobjects: type[%d] (%q) dataset[%d]: nil Handler requires a declared Schema", i, t.Id, j)
				}
				if err := schema.ValidateDatasetDecl(d.Schema); err != nil {
					return fmt.Errorf("spaceobjects: type[%d] (%q) dataset[%d] (%q): %w", i, t.Id, j, d.Name, err)
				}
			}
			if d.Name == "" {
				return fmt.Errorf("spaceobjects: type[%d] (%q) dataset[%d]: empty Name", i, t.Id, j)
			}
			if strings.HasPrefix(d.Name, "_") {
				// The "_" prefix is reserved for internal collections
				// (`<objectId>__history*`, `_meta`, `_detached`, …) —
				// a dataset named "_history" would collide with the
				// per-object history collections.
				return fmt.Errorf("spaceobjects: type[%d] (%q) dataset[%d]: name %q is reserved (\"_\" prefix)", i, t.Id, j, d.Name)
			}
			if d.DataVersion == "" {
				return fmt.Errorf("spaceobjects: type[%d] (%q) dataset[%d] (%q): empty DataVersion", i, t.Id, j, d.Name)
			}
			if _, dup := builtinDataVersions[d.Name]; dup {
				return fmt.Errorf("spaceobjects: type[%d] (%q) dataset[%d]: name %q is reserved by a built-in", i, t.Id, j, d.Name)
			}
			if _, dup := seenDatasets[d.Name]; dup {
				return fmt.Errorf("spaceobjects: type[%d] (%q) dataset[%d]: duplicate dataset name %q across catalog", i, t.Id, j, d.Name)
			}
			seenDatasets[d.Name] = struct{}{}
		}
		if err := validateStaticParts(t); err != nil {
			return fmt.Errorf("spaceobjects: type[%d]: %w", i, err)
		}
		if err := validatePropertyDecls(t.Id, t.Properties); err != nil {
			return fmt.Errorf("spaceobjects: type[%d]: %w", i, err)
		}
	}
	return nil
}

// validatePropertyDecls checks a registered type's or collection's
// static property declarations: well-formed unique ids, a known kind,
// a creatable scope (zero defaults to synced; derived is reserved for
// SDK built-ins).
func validatePropertyDecls(ownerId string, decls []handler.PropertyDecl) error {
	seenProps := make(map[string]struct{}, len(decls))
	for k, p := range decls {
		if p.Id == "" {
			return fmt.Errorf("(%q) property[%d]: empty Id", ownerId, k)
		}
		if p.Id == "id" || strings.HasPrefix(p.Id, "_") || strings.ContainsAny(p.Id, ".") {
			return fmt.Errorf("(%q) property[%d]: reserved or invalid Id %q (no \"id\", no \"_\" prefix, no dots)", ownerId, k, p.Id)
		}
		if propertyKindToSchema(p.Kind) == schema.KindUnknown {
			return fmt.Errorf("(%q) property[%d] (%q): invalid Kind %d", ownerId, k, p.Id, p.Kind)
		}
		switch p.Scope {
		case 0, schema.ScopeSynced, schema.ScopeAccount, schema.ScopeLocal:
		default:
			return fmt.Errorf("(%q) property[%d] (%q): invalid Scope %d (synced/account/local only)", ownerId, k, p.Id, p.Scope)
		}
		if _, dup := seenProps[p.Id]; dup {
			return fmt.Errorf("(%q) property[%d]: duplicate property Id %q", ownerId, k, p.Id)
		}
		seenProps[p.Id] = struct{}{}
	}
	return nil
}

// ValidateExternalModules checks the caller-supplied modules against
// the built-in and external datasets, the reserved type ids, and each
// other. Called once at sdk.Open after ValidateExternalTypes.
func ValidateExternalModules(extTypes []handler.Type, modules []handler.Module) error {
	names := make(map[string]struct{}, len(modules))
	datasets := make(map[string]struct{})
	for _, t := range extTypes {
		for _, d := range t.Datasets {
			datasets[d.Name] = struct{}{}
		}
	}
	for i, m := range modules {
		if m.Name == "" {
			return fmt.Errorf("spaceobjects: module[%d]: empty Name", i)
		}
		if err := schema.ValidateSlug("module", m.Name); err != nil {
			return fmt.Errorf("spaceobjects: module[%d]: %w", i, err)
		}
		if m.Name == types.RecordsModule {
			return fmt.Errorf("spaceobjects: module[%d]: name %q is the built-in records module", i, m.Name)
		}
		if _, reserved := ReservedTypeIds[m.Name]; reserved {
			return fmt.Errorf("spaceobjects: module[%d]: name %q is reserved for a built-in type", i, m.Name)
		}
		if isBuiltInCollectionId(m.Name) {
			// Modules own an objects-row namespace under their name;
			// the built-in collection's would shadow it.
			return fmt.Errorf("spaceobjects: module[%d]: name %q is a built-in collection", i, m.Name)
		}
		for _, t := range extTypes {
			if t.Id == m.Name {
				return fmt.Errorf("spaceobjects: module[%d]: name %q collides with a registered type id", i, m.Name)
			}
		}
		if _, dup := names[m.Name]; dup {
			return fmt.Errorf("spaceobjects: module[%d]: duplicate module name %q", i, m.Name)
		}
		names[m.Name] = struct{}{}
		if m.New == nil {
			return fmt.Errorf("spaceobjects: module[%d] (%q): New is required", i, m.Name)
		}
		if m.HandlerVersion < 0 || m.HandlerVersion > MaxModuleHandlerVersion {
			return fmt.Errorf("spaceobjects: module[%d] (%q): HandlerVersion %d out of range [0, %d]", i, m.Name, m.HandlerVersion, MaxModuleHandlerVersion)
		}
		if m.CanonicalOnly && m.Canonical == "" {
			return fmt.Errorf("spaceobjects: module[%d] (%q): CanonicalOnly requires Canonical", i, m.Name)
		}
		if m.Reserved && !m.CanonicalOnly {
			// A namespaced instance of a reserved module would be a
			// per-type collection nobody but the consumer may declare —
			// reservation exists for the one canonical install.
			return fmt.Errorf("spaceobjects: module[%d] (%q): Reserved requires CanonicalOnly", i, m.Name)
		}
		if m.Canonical != "" {
			if err := schema.ValidateSlug("canonical collection", m.Canonical); err != nil {
				return fmt.Errorf("spaceobjects: module[%d] (%q): %w", i, m.Name, err)
			}
			if _, dup := builtinDataVersions[m.Canonical]; dup {
				return fmt.Errorf("spaceobjects: module[%d] (%q): canonical %q is reserved by a built-in", i, m.Name, m.Canonical)
			}
			if _, dup := datasets[m.Canonical]; dup {
				return fmt.Errorf("spaceobjects: module[%d] (%q): canonical %q is already a registered dataset", i, m.Name, m.Canonical)
			}
			datasets[m.Canonical] = struct{}{}
			if m.DataVersion == "" {
				return fmt.Errorf("spaceobjects: module[%d] (%q): empty DataVersion", i, m.Name)
			}
			if _, err := moduleReg(m, handler.ModuleInstance{Collection: m.Canonical, Canonical: true}); err != nil {
				return fmt.Errorf("spaceobjects: module[%d] (%q): canonical instance: %w", i, m.Name, err)
			}
		}
		if !m.CanonicalOnly {
			if _, err := moduleReg(m, handler.ModuleInstance{TypeId: "probe", Key: "probe", Collection: "probe_probe"}); err != nil {
				return fmt.Errorf("spaceobjects: module[%d] (%q): namespaced instance: %w", i, m.Name, err)
			}
		}
		seenProps := make(map[string]struct{}, len(m.Properties))
		for k, p := range m.Properties {
			if p.Id == "" || p.Id == "id" || strings.HasPrefix(p.Id, "_") || strings.ContainsAny(p.Id, ".") {
				return fmt.Errorf("spaceobjects: module[%d] (%q) property[%d]: reserved or invalid Id %q", i, m.Name, k, p.Id)
			}
			if propertyKindToSchema(p.Kind) == schema.KindUnknown {
				return fmt.Errorf("spaceobjects: module[%d] (%q) property[%d] (%q): invalid Kind %d", i, m.Name, k, p.Id, p.Kind)
			}
			switch p.Scope {
			case 0, schema.ScopeSynced, schema.ScopeAccount, schema.ScopeLocal:
			default:
				return fmt.Errorf("spaceobjects: module[%d] (%q) property[%d] (%q): invalid Scope %d (synced/account/local only)", i, m.Name, k, p.Id, p.Scope)
			}
			if _, dup := seenProps[p.Id]; dup {
				return fmt.Errorf("spaceobjects: module[%d] (%q) property[%d]: duplicate property Id %q", i, m.Name, k, p.Id)
			}
			seenProps[p.Id] = struct{}{}
		}
	}
	// Static parts naming a module: the collection rule against the
	// registered modules, and the namespaced collections they mint must
	// not collide with anything else the catalog registers.
	infos := make([]types.ModuleInfo, 0, len(modules))
	byName := make(map[string]handler.Module, len(modules))
	for _, m := range modules {
		infos = append(infos, moduleInfoOf(m))
		byName[m.Name] = m
	}
	catalog := types.NewModules(infos...)
	for i, t := range extTypes {
		mods, err := staticModuleDatasets(t, catalog)
		if err != nil {
			return fmt.Errorf("spaceobjects: type[%d]: %w", i, err)
		}
		for _, md := range mods {
			if md.canonical {
				continue
			}
			if m, ok := byName[md.module]; ok && m.DataVersion == "" {
				// A static instance has no declaring schema state to stamp
				// (registered types mint no shortIds): the module's own
				// version is what peers gate against.
				return fmt.Errorf("spaceobjects: type[%d] (%q) part %q: module %q needs a DataVersion for a static namespaced instance", i, t.Id, md.partKey, md.module)
			}
			if _, dup := builtinDataVersions[md.collection]; dup {
				return fmt.Errorf("spaceobjects: type[%d] (%q) part %q: collection %q is reserved by a built-in", i, t.Id, md.partKey, md.collection)
			}
			if _, dup := datasets[md.collection]; dup {
				return fmt.Errorf("spaceobjects: type[%d] (%q) part %q: collection %q is already registered", i, t.Id, md.partKey, md.collection)
			}
			datasets[md.collection] = struct{}{}
		}
	}
	return nil
}

// MaxDatasetVersion caps Config.DatasetVersions entries so decimal-composed consumer versions stay below ComposeVersion's span.
const MaxDatasetVersion = 1_000

// MaxModuleHandlerVersion caps handler.Module.HandlerVersion so schema-backed modules compose losslessly with MaxDatasetVersion.
const MaxModuleHandlerVersion = 999

// ValidateDatasetVersions rejects empty keys and out-of-range version overrides at SDK open.
func ValidateDatasetVersions(versions map[string]int) error {
	for k, v := range versions {
		if k == "" {
			return errors.New("spaceobjects: datasetVersions: empty key")
		}
		if v < 1 || v > MaxDatasetVersion {
			return fmt.Errorf("spaceobjects: datasetVersions[%q]: version %d out of range [1, %d]", k, v, MaxDatasetVersion)
		}
	}
	return nil
}
