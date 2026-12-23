package storageschema

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

const (
	// SupportedLocationContractVersion 是当前支持的 Schema 位置契约版本。
	SupportedLocationContractVersion uint32 = 1

	// MaxLocationGuards 是顶层 location_guards 的最大数量上限。
	MaxLocationGuards = 16
	// MaxLocationSnapshotBytes 是持久化位置快照序列化后的最大字节上限。
	MaxLocationSnapshotBytes = 16 * 1024
)

// LocationRootFallback 描述 endpoint/prefix 字段在未显式配置或与顶层 Root 组合时的回退策略。
type LocationRootFallback string

const (
	LocationRootFallbackDefault             LocationRootFallback = ""
	LocationRootFallbackNever               LocationRootFallback = "never"
	LocationRootFallbackWhenEmpty           LocationRootFallback = "when_empty"
	LocationRootFallbackAlways              LocationRootFallback = "always"
	LocationRootFallbackWhenEndpointDiffers LocationRootFallback = "when_endpoint_differs"
)

// LocationGuardSpec 描述不进入普通表单/脱敏快照、仅用于历史换绑位置拦截的顶层守卫字段。
type LocationGuardSpec struct {
	ID              string    `json:"id"`
	Key             string    `json:"key"`
	Aliases         []string  `json:"aliases,omitempty"`
	Type            FieldType `json:"type"`
	CaseInsensitive bool      `json:"case_insensitive,omitempty"`
}

// LocationFieldSpec 描述单个规范化位置字段（endpoint / prefix / 固定容器 / 选择组成员）。
type LocationFieldSpec struct {
	Key             string               `json:"key"`
	Aliases         []string             `json:"aliases,omitempty"`
	Type            FieldType            `json:"type"`
	Default         any                  `json:"default,omitempty"`
	CaseInsensitive bool                 `json:"case_insensitive,omitempty"`
	RootFallback    LocationRootFallback `json:"root_fallback,omitempty"`
	Priority        int                  `json:"priority,omitempty"`
}

// LocationContainerComponent 描述位置签名中的一个有序容器组件（固定单字段或互斥选择组）。
type LocationContainerComponent struct {
	Kind    string              `json:"kind"` // "field" | "group"
	Key     string              `json:"key"`  // 固定字段 key 或选择组名
	Field   *LocationFieldSpec  `json:"field,omitempty"`
	Members []LocationFieldSpec `json:"members,omitempty"` // 仅 kind=="group"，按 priority 升序
}

// LocationSnapshot 是持久化在驱动实例配置中的规范化声明式位置描述快照。
//
// 仅保存位置比较所需的声明式元数据，不包含 UI、密钥、完整原始 Schema 或可执行表达式。
// 插件卸载或包目录删除后，宿主仍可依据该快照安全比较旧端后端位置。
type LocationSnapshot struct {
	ContractVersion     uint32                       `json:"contract_version"`
	DriverType          string                       `json:"driver_type"`
	PluginID            string                       `json:"plugin_id,omitempty"`
	SourceSchemaVersion uint32                       `json:"source_schema_version,omitempty"`
	SourceSchemaSHA256  string                       `json:"source_schema_sha256,omitempty"`
	RootSupported       bool                         `json:"root_supported,omitempty"`
	Endpoint            *LocationFieldSpec           `json:"endpoint,omitempty"`
	Prefix              *LocationFieldSpec           `json:"prefix,omitempty"`
	Containers          []LocationContainerComponent `json:"containers,omitempty"`
	Guards              []LocationGuardSpec          `json:"guards,omitempty"`
}

// IsEmpty 报告快照是否为空（未初始化）。
func (s LocationSnapshot) IsEmpty() bool {
	return s.ContractVersion == 0 &&
		strings.TrimSpace(s.DriverType) == "" &&
		strings.TrimSpace(s.PluginID) == "" &&
		s.Endpoint == nil &&
		s.Prefix == nil &&
		len(s.Containers) == 0 &&
		len(s.Guards) == 0
}

// HasLocationRoles 报告快照是否声明了至少一个实际位置角色（endpoint / container / prefix；guard 不计入）。
func (s LocationSnapshot) HasLocationRoles() bool {
	return s.Endpoint != nil || s.Prefix != nil || len(s.Containers) > 0
}

// Clone 返回深拷贝。
func (s LocationSnapshot) Clone() LocationSnapshot {
	out := LocationSnapshot{
		ContractVersion:     s.ContractVersion,
		DriverType:          strings.ToLower(strings.TrimSpace(s.DriverType)),
		PluginID:            strings.TrimSpace(s.PluginID),
		SourceSchemaVersion: s.SourceSchemaVersion,
		SourceSchemaSHA256:  strings.ToLower(strings.TrimSpace(s.SourceSchemaSHA256)),
		RootSupported:       s.RootSupported,
	}
	if s.Endpoint != nil {
		cp := cloneLocationFieldSpec(*s.Endpoint)
		out.Endpoint = &cp
	}
	if s.Prefix != nil {
		cp := cloneLocationFieldSpec(*s.Prefix)
		out.Prefix = &cp
	}
	if len(s.Containers) > 0 {
		out.Containers = make([]LocationContainerComponent, len(s.Containers))
		for i, c := range s.Containers {
			comp := LocationContainerComponent{
				Kind: c.Kind,
				Key:  c.Key,
			}
			if c.Field != nil {
				cp := cloneLocationFieldSpec(*c.Field)
				comp.Field = &cp
			}
			if len(c.Members) > 0 {
				comp.Members = make([]LocationFieldSpec, len(c.Members))
				for j, m := range c.Members {
					comp.Members[j] = cloneLocationFieldSpec(m)
				}
			}
			out.Containers[i] = comp
		}
	}
	if len(s.Guards) > 0 {
		out.Guards = make([]LocationGuardSpec, len(s.Guards))
		for i, g := range s.Guards {
			out.Guards[i] = LocationGuardSpec{
				ID:              g.ID,
				Key:             g.Key,
				Aliases:         append([]string(nil), g.Aliases...),
				Type:            g.Type,
				CaseInsensitive: g.CaseInsensitive,
			}
		}
	}
	return out
}

func cloneLocationFieldSpec(in LocationFieldSpec) LocationFieldSpec {
	return LocationFieldSpec{
		Key:             in.Key,
		Aliases:         append([]string(nil), in.Aliases...),
		Type:            in.Type,
		Default:         in.Default,
		CaseInsensitive: in.CaseInsensitive,
		RootFallback:    in.RootFallback,
		Priority:        in.Priority,
	}
}

// Validate 校验持久化位置快照的格式、契约版本、容量上限与字段/组合法性。
func (s LocationSnapshot) Validate() error {
	if s.IsEmpty() {
		return fmt.Errorf("location_snapshot is empty")
	}
	if s.ContractVersion > SupportedLocationContractVersion {
		return fmt.Errorf("unsupported location_snapshot contract_version %d", s.ContractVersion)
	}
	if strings.TrimSpace(s.DriverType) == "" {
		return fmt.Errorf("location_snapshot driver_type is required")
	}
	if len(s.Containers) > MaxFields {
		return fmt.Errorf("location_snapshot containers exceed max %d", MaxFields)
	}
	if len(s.Guards) > MaxLocationGuards {
		return fmt.Errorf("location_snapshot guards exceed max %d", MaxLocationGuards)
	}
	if s.Endpoint != nil {
		if err := validateSnapshotFieldSpec(s.Endpoint, LocationRoleEndpoint); err != nil {
			return err
		}
	}
	if s.Prefix != nil {
		if err := validateSnapshotFieldSpec(s.Prefix, LocationRolePrefix); err != nil {
			return err
		}
	}
	seenCompKeys := make(map[string]struct{}, len(s.Containers))
	for _, c := range s.Containers {
		ck := strings.ToLower(strings.TrimSpace(c.Key))
		if ck == "" {
			return fmt.Errorf("location_snapshot container component key is empty")
		}
		if _, dup := seenCompKeys[ck]; dup {
			return fmt.Errorf("location_snapshot duplicate container key %q", c.Key)
		}
		seenCompKeys[ck] = struct{}{}
		switch c.Kind {
		case "field":
			if c.Field == nil {
				return fmt.Errorf("location_snapshot container field %q is nil", c.Key)
			}
			if err := validateSnapshotFieldSpec(c.Field, LocationRoleContainer); err != nil {
				return err
			}
		case "group":
			if len(c.Members) < 2 {
				return fmt.Errorf("location_snapshot container group %q must have at least 2 members", c.Key)
			}
			var groupType FieldType
			seenPrio := make(map[int]struct{}, len(c.Members))
			for idx, m := range c.Members {
				if err := validateSnapshotFieldSpec(&m, LocationRoleContainer); err != nil {
					return err
				}
				if idx == 0 {
					groupType = m.Type
				} else if m.Type != groupType {
					return fmt.Errorf("location_snapshot container group %q has mixed member types (%s vs %s)", c.Key, groupType, m.Type)
				}
				if _, dup := seenPrio[m.Priority]; dup {
					return fmt.Errorf("location_snapshot container group %q has duplicate priority %d", c.Key, m.Priority)
				}
				seenPrio[m.Priority] = struct{}{}
			}
		default:
			return fmt.Errorf("location_snapshot container %q has invalid kind %q", c.Key, c.Kind)
		}
	}
	seenGuardIDs := make(map[string]struct{}, len(s.Guards))
	for _, g := range s.Guards {
		gid := strings.ToLower(strings.TrimSpace(g.ID))
		if gid == "" || strings.TrimSpace(g.Key) == "" {
			return fmt.Errorf("location_snapshot guard requires non-empty id and key")
		}
		if _, dup := seenGuardIDs[gid]; dup {
			return fmt.Errorf("location_snapshot duplicate guard id %q", g.ID)
		}
		seenGuardIDs[gid] = struct{}{}
		if !isScalarLocationType(g.Type) {
			return fmt.Errorf("location_snapshot guard %q must have scalar type, got %q", g.ID, g.Type)
		}
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return fmt.Errorf("marshal location_snapshot: %w", err)
	}
	if len(raw) > MaxLocationSnapshotBytes {
		return fmt.Errorf("location_snapshot exceeds max %d bytes", MaxLocationSnapshotBytes)
	}
	return nil
}

func validateSnapshotFieldSpec(f *LocationFieldSpec, role LocationRole) error {
	if strings.TrimSpace(f.Key) == "" {
		return fmt.Errorf("location_snapshot %s field key is empty", role)
	}
	switch role {
	case LocationRoleEndpoint:
		if f.Type != FieldTypeString {
			return fmt.Errorf("location_snapshot endpoint %q must be string", f.Key)
		}
		if f.RootFallback != "" && f.RootFallback != LocationRootFallbackNever && f.RootFallback != LocationRootFallbackWhenEmpty {
			return fmt.Errorf("location_snapshot endpoint %q has invalid root_fallback %q", f.Key, f.RootFallback)
		}
	case LocationRolePrefix:
		if f.Type != FieldTypeString {
			return fmt.Errorf("location_snapshot prefix %q must be string", f.Key)
		}
		if f.RootFallback != "" &&
			f.RootFallback != LocationRootFallbackAlways &&
			f.RootFallback != LocationRootFallbackWhenEndpointDiffers &&
			f.RootFallback != LocationRootFallbackNever {
			return fmt.Errorf("location_snapshot prefix %q has invalid root_fallback %q", f.Key, f.RootFallback)
		}
	case LocationRoleContainer:
		if !isScalarLocationType(f.Type) {
			return fmt.Errorf("location_snapshot container %q must be scalar type, got %q", f.Key, f.Type)
		}
	}
	return nil
}

func isScalarLocationType(ft FieldType) bool {
	switch ft {
	case FieldTypeString, FieldTypeEnum, FieldTypeInteger, FieldTypeBoolean:
		return true
	default:
		return false
	}
}

// validateAndCompileLocationContract 校验位置契约 v1 声明并编译有序容器组件与守卫列表。
func validateAndCompileLocationContract(sc *ConfigSchema, cs *CompiledSchema) error {
	if sc.LocationContractVersion != 0 && sc.LocationContractVersion != SupportedLocationContractVersion {
		return fmt.Errorf("unsupported location_contract_version %d (supported: %d)", sc.LocationContractVersion, SupportedLocationContractVersion)
	}

	usedV1Metadata := len(sc.LocationGuards) > 0
	for i := range sc.Fields {
		f := &sc.Fields[i]
		f.LocationGroup = strings.TrimSpace(f.LocationGroup)
		f.LocationRootFallback = LocationRootFallback(strings.ToLower(strings.TrimSpace(string(f.LocationRootFallback))))

		hasGroup := f.LocationGroup != ""
		hasPrio := f.LocationPriority != nil
		hasFallback := f.LocationRootFallback != LocationRootFallbackDefault
		if hasGroup || hasPrio || hasFallback {
			usedV1Metadata = true
		}

		if hasGroup != hasPrio {
			return fmt.Errorf("config schema field %q must declare location_group and location_priority together", f.Key)
		}
		if hasGroup && f.LocationRole != LocationRoleContainer {
			return fmt.Errorf("config schema field %q declares location_group but location_role is %q (must be container)", f.Key, f.LocationRole)
		}
		if hasGroup && !isValidFieldKey(f.LocationGroup) {
			return fmt.Errorf("config schema field %q has invalid location_group %q", f.Key, f.LocationGroup)
		}
		if hasFallback {
			switch f.LocationRole {
			case LocationRoleEndpoint:
				if f.LocationRootFallback != LocationRootFallbackNever && f.LocationRootFallback != LocationRootFallbackWhenEmpty {
					return fmt.Errorf("config schema endpoint field %q has invalid location_root_fallback %q (allowed: never, when_empty)", f.Key, f.LocationRootFallback)
				}
			case LocationRolePrefix:
				if f.LocationRootFallback != LocationRootFallbackAlways &&
					f.LocationRootFallback != LocationRootFallbackWhenEndpointDiffers &&
					f.LocationRootFallback != LocationRootFallbackNever {
					return fmt.Errorf("config schema prefix field %q has invalid location_root_fallback %q (allowed: always, when_endpoint_differs, never)", f.Key, f.LocationRootFallback)
				}
			default:
				return fmt.Errorf("config schema field %q declares location_root_fallback but location_role is %q (must be endpoint or prefix)", f.Key, f.LocationRole)
			}
		}
	}

	if usedV1Metadata && sc.LocationContractVersion != SupportedLocationContractVersion {
		return fmt.Errorf("config schema uses location contract v1 metadata without declaring location_contract_version=%d", SupportedLocationContractVersion)
	}

	// 编译有序容器组件：固定字段按声明顺序，选择组按首个成员声明顺序占据一个组件。
	groupMembers := make(map[string][]*SchemaField)
	groupOrder := make(map[string]int)
	var components []LocationContainerComponent
	compIndexByKey := make(map[string]int)

	for _, f := range cs.containerFields {
		if f.LocationGroup == "" {
			ck := strings.ToLower(f.Key)
			if _, dup := compIndexByKey[ck]; dup {
				return fmt.Errorf("config schema container component key conflict %q", f.Key)
			}
			spec := fieldToLocationSpec(f)
			compIndexByKey[ck] = len(components)
			components = append(components, LocationContainerComponent{
				Kind:  "field",
				Key:   f.Key,
				Field: &spec,
			})
			continue
		}
		gk := strings.ToLower(f.LocationGroup)
		if _, exists := groupMembers[gk]; !exists {
			if _, dup := compIndexByKey[gk]; dup {
				return fmt.Errorf("config schema location_group %q conflicts with fixed container field key", f.LocationGroup)
			}
			groupOrder[gk] = len(components)
			compIndexByKey[gk] = len(components)
			components = append(components, LocationContainerComponent{
				Kind: "group",
				Key:  f.LocationGroup,
			})
		}
		groupMembers[gk] = append(groupMembers[gk], f)
	}

	for gk, members := range groupMembers {
		if len(members) < 2 {
			return fmt.Errorf("config schema location_group %q must have at least 2 container fields, got %d", members[0].LocationGroup, len(members))
		}
		baseType := members[0].Type
		seenPrio := make(map[int]struct{}, len(members))
		specs := make([]LocationFieldSpec, 0, len(members))
		for _, m := range members {
			if m.Type != baseType {
				return fmt.Errorf("config schema location_group %q has mismatched field types (%s vs %s)", m.LocationGroup, baseType, m.Type)
			}
			prio := *m.LocationPriority
			if _, dup := seenPrio[prio]; dup {
				return fmt.Errorf("config schema location_group %q has duplicate location_priority %d", m.LocationGroup, prio)
			}
			seenPrio[prio] = struct{}{}
			specs = append(specs, fieldToLocationSpec(m))
		}
		sort.Slice(specs, func(i, j int) bool { return specs[i].Priority < specs[j].Priority })
		components[groupOrder[gk]].Members = specs
	}

	// 校验顶层 location_guards。
	if len(sc.LocationGuards) > MaxLocationGuards {
		return fmt.Errorf("config schema has %d location_guards (max %d)", len(sc.LocationGuards), MaxLocationGuards)
	}
	seenGuardIDs := make(map[string]struct{}, len(sc.LocationGuards))
	seenGuardKeys := make(map[string]struct{}, len(sc.LocationGuards)*2)
	guards := make([]LocationGuardSpec, 0, len(sc.LocationGuards))
	for i := range sc.LocationGuards {
		g := sc.LocationGuards[i]
		g.ID = strings.TrimSpace(g.ID)
		g.Key = strings.TrimSpace(g.Key)
		g.Type = FieldType(strings.ToLower(strings.TrimSpace(string(g.Type))))
		if !isValidFieldKey(g.ID) {
			return fmt.Errorf("config schema location_guard[%d] has invalid id %q", i, g.ID)
		}
		if !isValidFieldKey(g.Key) {
			return fmt.Errorf("config schema location_guard %q has invalid key %q", g.ID, g.Key)
		}
		if !isScalarLocationType(g.Type) {
			return fmt.Errorf("config schema location_guard %q must have scalar type, got %q", g.ID, g.Type)
		}
		lid := strings.ToLower(g.ID)
		if _, dup := seenGuardIDs[lid]; dup {
			return fmt.Errorf("config schema duplicate location_guard id %q", g.ID)
		}
		seenGuardIDs[lid] = struct{}{}

		if len(g.Aliases) > MaxAliasesPerField {
			return fmt.Errorf("config schema location_guard %q has %d aliases (max %d)", g.ID, len(g.Aliases), MaxAliasesPerField)
		}
		cleanAliases := make([]string, 0, len(g.Aliases))
		allKeys := append([]string{g.Key}, g.Aliases...)
		for idx, k := range allKeys {
			k = strings.TrimSpace(k)
			if !isValidFieldKey(k) {
				return fmt.Errorf("config schema location_guard %q has invalid alias %q", g.ID, k)
			}
			lk := strings.ToLower(k)
			if lk == ReservedStateBackupKey {
				return fmt.Errorf("config schema location_guard %q cannot declare reserved key %q", g.ID, ReservedStateBackupKey)
			}
			if _, existsInFields := cs.aliasToCanonical[lk]; existsInFields {
				return fmt.Errorf("config schema location_guard %q key/alias %q conflicts with normal field", g.ID, k)
			}
			if _, dup := seenGuardKeys[lk]; dup {
				return fmt.Errorf("config schema location_guard %q duplicate key/alias %q", g.ID, k)
			}
			seenGuardKeys[lk] = struct{}{}
			if idx > 0 {
				cleanAliases = append(cleanAliases, k)
			}
		}
		g.Aliases = cleanAliases
		guards = append(guards, g)
	}

	cs.locationContractVersion = sc.LocationContractVersion
	cs.containerComponents = components
	cs.locationGuards = guards
	return nil
}

func fieldToLocationSpec(f *SchemaField) LocationFieldSpec {
	prio := 0
	if f.LocationPriority != nil {
		prio = *f.LocationPriority
	}
	return LocationFieldSpec{
		Key:             f.Key,
		Aliases:         append([]string(nil), f.Aliases...),
		Type:            f.Type,
		Default:         f.Default,
		CaseInsensitive: f.LocationCaseInsensitive,
		RootFallback:    f.LocationRootFallback,
		Priority:        prio,
	}
}

// LocationContractVersion 返回 Schema 声明的位置契约版本（0 表示旧契约，1 表示位置契约 v1）。
func (s *CompiledSchema) LocationContractVersion() uint32 {
	if s == nil {
		return 0
	}
	return s.locationContractVersion
}

// LocationGuards 返回编译后的有序位置守卫列表副本。
func (s *CompiledSchema) LocationGuards() []LocationGuardSpec {
	if s == nil || len(s.locationGuards) == 0 {
		return nil
	}
	out := make([]LocationGuardSpec, len(s.locationGuards))
	copy(out, s.locationGuards)
	return out
}

// BuildLocationSnapshot 从 Ready CompiledSchema 生成可持久化的规范化位置快照。
func (s *CompiledSchema) BuildLocationSnapshot(pluginID string) LocationSnapshot {
	if s == nil {
		return LocationSnapshot{}
	}
	snap := LocationSnapshot{
		ContractVersion:     s.locationContractVersion,
		DriverType:          s.DriverType,
		PluginID:            strings.TrimSpace(pluginID),
		SourceSchemaVersion: s.Version,
		SourceSchemaSHA256:  s.SHA256,
		RootSupported:       s.RootSupported(),
	}
	if s.endpointField != nil {
		spec := fieldToLocationSpec(s.endpointField)
		snap.Endpoint = &spec
	}
	if s.prefixField != nil {
		spec := fieldToLocationSpec(s.prefixField)
		snap.Prefix = &spec
	}
	if len(s.containerComponents) > 0 {
		snap.Containers = make([]LocationContainerComponent, len(s.containerComponents))
		copy(snap.Containers, s.containerComponents)
	}
	if len(s.locationGuards) > 0 {
		snap.Guards = make([]LocationGuardSpec, len(s.locationGuards))
		copy(snap.Guards, s.locationGuards)
	}
	return snap.Clone()
}
