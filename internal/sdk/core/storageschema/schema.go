// Package storageschema 定义存储驱动与托管存储插件配置 Schema 的纯数据模型、
// 安全校验器、原始字节摘要计算、类型归一与前置字段校验。
//
// 本包仅依赖 Go 标准库，可被 core/app、config、core/storage、service/storage
// 与 service/app/expand 共同引用而无循环依赖。
package storageschema

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// SupportedSchemaVersion 是当前受支持的存储配置 Schema 版本号。
	SupportedSchemaVersion uint32 = 1

	// 容量与安全硬上限（防止恶意包 DoS）。
	MaxSchemaBytes      = 32 * 1024
	MaxFields           = 64
	MaxGroups           = 16
	MaxAliasesPerField  = 8
	MaxPatternBytes     = 256
	MaxEnumOptions      = 64
	MaxLabelBytes       = 128
	MaxDescriptionBytes = 512

	// ReservedStateBackupKey 是系统保留配置键，禁止任何插件在 key 或 aliases 中声明。
	ReservedStateBackupKey = "statebackup_enabled"
)

// SchemaState 描述存储驱动或插件的 Schema 解析状态。
// 严格区分旧插件从未声明（None）与已声明但损坏/缺失（Unavailable / DigestMismatch）。
type SchemaState string

const (
	SchemaStateNone           SchemaState = "none"
	SchemaStateReady          SchemaState = "ready"
	SchemaStateUnavailable    SchemaState = "unavailable"
	SchemaStateDigestMismatch SchemaState = "digest_mismatch"
)

// FieldType 描述 Schema 字段的数据类型。
type FieldType string

const (
	FieldTypeString      FieldType = "string"
	FieldTypeInteger     FieldType = "integer"
	FieldTypeNumber      FieldType = "number"
	FieldTypeBoolean     FieldType = "boolean"
	FieldTypeEnum        FieldType = "enum"
	FieldTypeStringArray FieldType = "string_array"
)

// ManagedKind 描述字段是否由宿主运行时托管。
type ManagedKind string

const (
	ManagedNone  ManagedKind = ""
	ManagedOAuth ManagedKind = "oauth"
)

// LocationRole 描述字段在第三方后端位置签名中扮演的角色。
type LocationRole string

const (
	LocationRoleNone      LocationRole = ""
	LocationRoleEndpoint  LocationRole = "endpoint"
	LocationRoleContainer LocationRole = "container"
	LocationRolePrefix    LocationRole = "prefix"
)

// AuthMode 描述驱动认证模式提示。
type AuthMode string

const (
	AuthModeNone   AuthMode = "none"
	AuthModeStatic AuthMode = "static"
	AuthModeOAuth  AuthMode = "oauth"
)

// ConfigSchema 是存储配置 Schema 的声明式 JSON 结构。
type ConfigSchema struct {
	SchemaVersion           uint32              `json:"schema_version"`
	DriverType              string              `json:"driver_type,omitempty"`
	AuthMode                AuthMode            `json:"auth_mode,omitempty"`
	LocationContractVersion uint32              `json:"location_contract_version,omitempty"`
	LocationGuards          []LocationGuardSpec `json:"location_guards,omitempty"`
	Root                    *RootFieldSpec      `json:"root,omitempty"`
	Groups                  []SchemaGroup       `json:"groups,omitempty"`
	Fields                  []SchemaField       `json:"fields"`
}

// RootFieldSpec 描述驱动顶层 Root 字段的支持与必填语义及展示提示。
type RootFieldSpec struct {
	Supported       *bool  `json:"supported,omitempty"`
	Required        bool   `json:"required,omitempty"`
	Label           string `json:"label,omitempty"`
	LabelI18n       string `json:"label_i18n,omitempty"`
	Description     string `json:"description,omitempty"`
	DescriptionI18n string `json:"description_i18n,omitempty"`
	Placeholder     string `json:"placeholder,omitempty"`
}

// SchemaGroup 描述表单分组元数据。
type SchemaGroup struct {
	ID          string `json:"id"`
	Label       string `json:"label,omitempty"`
	LabelI18n   string `json:"label_i18n,omitempty"`
	Order       int    `json:"order,omitempty"`
	Collapsible bool   `json:"collapsible,omitempty"`
}

// SchemaField 描述单个 settings 配置项。
type SchemaField struct {
	Key                     string           `json:"key"`
	Aliases                 []string         `json:"aliases,omitempty"`
	Type                    FieldType        `json:"type"`
	Required                bool             `json:"required,omitempty"`
	Default                 any              `json:"default,omitempty"`
	Secret                  bool             `json:"secret,omitempty"`
	Managed                 ManagedKind      `json:"managed,omitempty"`
	LocationRole            LocationRole         `json:"location_role,omitempty"`
	LocationCaseInsensitive bool                 `json:"location_case_insensitive,omitempty"`
	LocationGroup           string               `json:"location_group,omitempty"`
	LocationPriority        *int                 `json:"location_priority,omitempty"`
	LocationRootFallback    LocationRootFallback `json:"location_root_fallback,omitempty"`
	Validation              *FieldValidation     `json:"validation,omitempty"`
	UI                      *FieldUI         `json:"ui,omitempty"`
}

// FieldValidation 描述单字段轻量前置校验规则。
type FieldValidation struct {
	Min         *float64     `json:"min,omitempty"`
	Max         *float64     `json:"max,omitempty"`
	MultipleOf  *int64       `json:"multiple_of,omitempty"`
	MinLength   *int         `json:"min_length,omitempty"`
	MaxLength   *int         `json:"max_length,omitempty"`
	Pattern     string       `json:"pattern,omitempty"`
	Format      string       `json:"format,omitempty"`
	EnumOptions []EnumOption `json:"enum_options,omitempty"`
}

// EnumOption 描述枚举候选值。
type EnumOption struct {
	Value     string `json:"value"`
	Label     string `json:"label,omitempty"`
	LabelI18n string `json:"label_i18n,omitempty"`
}

// FieldUI 描述纯声明式表单展示提示。
type FieldUI struct {
	Group           string            `json:"group,omitempty"`
	Order           int               `json:"order,omitempty"`
	Widget          string            `json:"widget,omitempty"`
	Label           string            `json:"label,omitempty"`
	LabelI18n       string            `json:"label_i18n,omitempty"`
	Description     string            `json:"description,omitempty"`
	DescriptionI18n string            `json:"description_i18n,omitempty"`
	Placeholder     string            `json:"placeholder,omitempty"`
	VisibleWhen     *VisibleCondition `json:"visible_when,omitempty"`
}

// VisibleCondition 描述单字段简单显示条件（禁止嵌套与任意表达式）。
type VisibleCondition struct {
	Field    string `json:"field"`
	Eq       any    `json:"eq,omitempty"`
	NotEmpty *bool  `json:"not_empty,omitempty"`
}

// FieldProtectionSnapshot 保存某份 Schema 或历史实例的静态敏感键与托管键分类快照（均含规范键与全部别名）。
type FieldProtectionSnapshot struct {
	SourcePluginID     string   `json:"source_plugin_id,omitempty"`
	SourceSchemaSHA256 string   `json:"source_schema_sha256,omitempty"`
	SecretKeys         []string `json:"secret_keys,omitempty"`
	ManagedKeys        []string `json:"managed_keys,omitempty"`
}

// IsEmpty 报告快照是否不含任何来源或受保护键。
func (p FieldProtectionSnapshot) IsEmpty() bool {
	return strings.TrimSpace(p.SourcePluginID) == "" &&
		strings.TrimSpace(p.SourceSchemaSHA256) == "" &&
		len(p.SecretKeys) == 0 &&
		len(p.ManagedKeys) == 0
}

// HasKeys 报告快照是否包含任意静态敏感键或托管键。
func (p FieldProtectionSnapshot) HasKeys() bool {
	return len(p.SecretKeys) > 0 || len(p.ManagedKeys) > 0
}

// Clone 返回深拷贝。
func (p FieldProtectionSnapshot) Clone() FieldProtectionSnapshot {
	return FieldProtectionSnapshot{
		SourcePluginID:     strings.TrimSpace(p.SourcePluginID),
		SourceSchemaSHA256: strings.ToLower(strings.TrimSpace(p.SourceSchemaSHA256)),
		SecretKeys:         normalizeKeyList(p.SecretKeys),
		ManagedKeys:        normalizeKeyList(p.ManagedKeys),
	}
}

// Merge 合并两份保护快照（键集合取并集，优先保留非空来源元数据）。
func (p FieldProtectionSnapshot) Merge(other FieldProtectionSnapshot) FieldProtectionSnapshot {
	out := p.Clone()
	other = other.Clone()
	if other.SourcePluginID != "" {
		out.SourcePluginID = other.SourcePluginID
	}
	if other.SourceSchemaSHA256 != "" {
		out.SourceSchemaSHA256 = other.SourceSchemaSHA256
	}
	out.SecretKeys = normalizeKeyList(append(out.SecretKeys, other.SecretKeys...))
	out.ManagedKeys = normalizeKeyList(append(out.ManagedKeys, other.ManagedKeys...))
	return out
}

// FilterPresent 仅保留在 settings 中实际存在（大小写不敏感）的受保护键。
func (p FieldProtectionSnapshot) FilterPresent(settings map[string]any) FieldProtectionSnapshot {
	if len(settings) == 0 {
		return FieldProtectionSnapshot{
			SourcePluginID:     strings.TrimSpace(p.SourcePluginID),
			SourceSchemaSHA256: strings.ToLower(strings.TrimSpace(p.SourceSchemaSHA256)),
		}
	}
	present := make(map[string]struct{}, len(settings))
	for k := range settings {
		present[strings.ToLower(strings.TrimSpace(k))] = struct{}{}
	}
	filter := func(keys []string) []string {
		var out []string
		for _, k := range keys {
			lk := strings.ToLower(strings.TrimSpace(k))
			if lk == "" {
				continue
			}
			if _, ok := present[lk]; ok {
				out = append(out, lk)
			}
		}
		return normalizeKeyList(out)
	}
	return FieldProtectionSnapshot{
		SourcePluginID:     strings.TrimSpace(p.SourcePluginID),
		SourceSchemaSHA256: strings.ToLower(strings.TrimSpace(p.SourceSchemaSHA256)),
		SecretKeys:         filter(p.SecretKeys),
		ManagedKeys:        filter(p.ManagedKeys),
	}
}

// SchemaFingerprint 记录一次预检/提交中某端绑定对应的 Schema 身份、状态与摘要。
type SchemaFingerprint struct {
	PluginID string
	State    SchemaState
	Version  uint32
	SHA256   string
}

// Equal 判断两份指纹是否完全一致。
func (f SchemaFingerprint) Equal(other SchemaFingerprint) bool {
	return strings.TrimSpace(f.PluginID) == strings.TrimSpace(other.PluginID) &&
		f.State == other.State &&
		f.Version == other.Version &&
		strings.EqualFold(strings.TrimSpace(f.SHA256), strings.TrimSpace(other.SHA256))
}

// SchemaValidationError 表示字段级配置校验或冲突错误。
type SchemaValidationError struct {
	Field  string
	Rule   string
	Detail string
}

func (e *SchemaValidationError) Error() string {
	if e == nil {
		return ""
	}
	if e.Detail != "" {
		return e.Detail
	}
	return fmt.Sprintf("invalid %s (%s)", e.Field, e.Rule)
}

// CompiledSchema 是校验并预编译索引后的只读配置 Schema。
type CompiledSchema struct {
	Schema     ConfigSchema
	Raw        []byte
	SHA256     string
	Version    uint32
	DriverType string

	fieldsByKey      map[string]*SchemaField
	aliasToCanonical map[string]string
	aliasGroups      map[string][]string
	regexes          map[string]*regexp.Regexp
	enumSets         map[string]map[string]struct{}

	secretKeys  []string
	managedKeys []string
	secretSet   map[string]struct{}
	managedSet  map[string]struct{}

	declaredLocationRoles   bool
	hasEndpoint             bool
	hasPrefix               bool
	endpointField           *SchemaField
	prefixField             *SchemaField
	containerFields         []*SchemaField
	containerKeys           []string
	locationContractVersion uint32
	containerComponents     []LocationContainerComponent
	locationGuards          []LocationGuardSpec
}

// ComputeSHA256 计算原始 UTF-8 字节的 lowercase hex SHA-256。
func ComputeSHA256(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Parse 解析并严格校验原始 Schema JSON 字节。
// expectedDriverType 非空时强制要求 schema.driver_type 与之一致（忽略大小写与空白）。
func Parse(raw []byte, expectedDriverType string) (*CompiledSchema, error) {
	if len(raw) == 0 {
		return nil, errors.New("config schema is empty")
	}
	if len(raw) > MaxSchemaBytes {
		return nil, fmt.Errorf("config schema exceeds max size %d bytes (got %d)", MaxSchemaBytes, len(raw))
	}
	if !utf8.Valid(raw) {
		return nil, errors.New("config schema must be valid UTF-8")
	}

	var sc ConfigSchema
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&sc); err != nil {
		return nil, fmt.Errorf("decode config schema: %w", err)
	}
	// 禁止尾随多余 JSON token。
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.New("config schema contains trailing content")
	}

	if sc.SchemaVersion != SupportedSchemaVersion {
		return nil, fmt.Errorf("unsupported config schema_version %d (want %d)", sc.SchemaVersion, SupportedSchemaVersion)
	}

	sc.DriverType = strings.ToLower(strings.TrimSpace(sc.DriverType))
	want := strings.ToLower(strings.TrimSpace(expectedDriverType))
	if want != "" {
		if !isValidDriverTypeToken(sc.DriverType) {
			return nil, fmt.Errorf("invalid config schema driver_type %q", sc.DriverType)
		}
		if sc.DriverType != want {
			return nil, fmt.Errorf("config schema driver_type %q does not match expected %q", sc.DriverType, want)
		}
	} else if sc.DriverType != "" && !isValidDriverTypeToken(sc.DriverType) {
		return nil, fmt.Errorf("invalid config schema driver_type %q", sc.DriverType)
	}

	sc.AuthMode = AuthMode(strings.ToLower(strings.TrimSpace(string(sc.AuthMode))))
	switch sc.AuthMode {
	case "":
		sc.AuthMode = AuthModeStatic
	case AuthModeNone, AuthModeStatic, AuthModeOAuth:
	default:
		return nil, fmt.Errorf("invalid config schema auth_mode %q", sc.AuthMode)
	}

	if sc.Root != nil {
		if err := validateTextLimits("root", sc.Root.Label, sc.Root.Placeholder, sc.Root.Description); err != nil {
			return nil, err
		}
	}

	if len(sc.Groups) > MaxGroups {
		return nil, fmt.Errorf("config schema groups exceed limit %d", MaxGroups)
	}
	groupIDs := make(map[string]struct{}, len(sc.Groups))
	for i := range sc.Groups {
		g := &sc.Groups[i]
		g.ID = strings.TrimSpace(g.ID)
		if g.ID == "" {
			return nil, fmt.Errorf("config schema groups[%d].id is required", i)
		}
		if _, dup := groupIDs[g.ID]; dup {
			return nil, fmt.Errorf("config schema duplicate group id %q", g.ID)
		}
		if len(g.Label) > MaxLabelBytes {
			return nil, fmt.Errorf("config schema group %q label exceeds %d bytes", g.ID, MaxLabelBytes)
		}
		groupIDs[g.ID] = struct{}{}
	}

	if len(sc.Fields) > MaxFields {
		return nil, fmt.Errorf("config schema fields exceed limit %d", MaxFields)
	}

	cs := &CompiledSchema{
		Raw:              append([]byte(nil), raw...),
		SHA256:           ComputeSHA256(raw),
		Version:          sc.SchemaVersion,
		DriverType:       sc.DriverType,
		fieldsByKey:      make(map[string]*SchemaField, len(sc.Fields)),
		aliasToCanonical: make(map[string]string, len(sc.Fields)*2),
		aliasGroups:      make(map[string][]string, len(sc.Fields)),
		regexes:          make(map[string]*regexp.Regexp),
		enumSets:         make(map[string]map[string]struct{}),
		secretSet:        make(map[string]struct{}),
		managedSet:       make(map[string]struct{}),
	}

	var secretKeys, managedKeys []string

	for i := range sc.Fields {
		f := &sc.Fields[i]
		f.Key = strings.TrimSpace(f.Key)
		if !isValidFieldKey(f.Key) {
			return nil, fmt.Errorf("config schema fields[%d].key %q is invalid", i, f.Key)
		}
		if strings.EqualFold(f.Key, ReservedStateBackupKey) {
			return nil, fmt.Errorf("config schema field key %q is reserved", f.Key)
		}
		lowerKey := strings.ToLower(f.Key)
		if prev, dup := cs.aliasToCanonical[lowerKey]; dup {
			return nil, fmt.Errorf("config schema duplicate key/alias %q (conflicts with %q)", f.Key, prev)
		}
		cs.aliasToCanonical[lowerKey] = f.Key
		group := []string{f.Key}

		if len(f.Aliases) > MaxAliasesPerField {
			return nil, fmt.Errorf("config schema field %q exceeds max aliases %d", f.Key, MaxAliasesPerField)
		}
		normAliases := make([]string, 0, len(f.Aliases))
		for _, a := range f.Aliases {
			a = strings.TrimSpace(a)
			if a == "" {
				return nil, fmt.Errorf("config schema field %q contains empty alias", f.Key)
			}
			if !isValidFieldKey(strings.ToLower(a)) {
				return nil, fmt.Errorf("config schema field %q has invalid alias %q", f.Key, a)
			}
			if strings.EqualFold(a, ReservedStateBackupKey) {
				return nil, fmt.Errorf("config schema field %q alias %q is reserved", f.Key, a)
			}
			la := strings.ToLower(a)
			if prev, dup := cs.aliasToCanonical[la]; dup {
				return nil, fmt.Errorf("config schema field %q alias %q conflicts with %q", f.Key, a, prev)
			}
			cs.aliasToCanonical[la] = f.Key
			normAliases = append(normAliases, a)
			group = append(group, a)
		}
		f.Aliases = normAliases
		cs.aliasGroups[f.Key] = group

		f.Type = FieldType(strings.ToLower(strings.TrimSpace(string(f.Type))))
		switch f.Type {
		case FieldTypeString, FieldTypeInteger, FieldTypeNumber, FieldTypeBoolean, FieldTypeEnum, FieldTypeStringArray:
		default:
			return nil, fmt.Errorf("config schema field %q has unsupported type %q", f.Key, f.Type)
		}

		f.Managed = ManagedKind(strings.ToLower(strings.TrimSpace(string(f.Managed))))
		switch f.Managed {
		case ManagedNone, ManagedOAuth:
		default:
			return nil, fmt.Errorf("config schema field %q has unsupported managed %q", f.Key, f.Managed)
		}
		if f.Secret && f.Managed == ManagedOAuth {
			return nil, fmt.Errorf("config schema field %q cannot set both secret=true and managed=oauth", f.Key)
		}

		f.LocationRole = LocationRole(strings.ToLower(strings.TrimSpace(string(f.LocationRole))))
		switch f.LocationRole {
		case LocationRoleNone:
		case LocationRoleEndpoint:
			if f.Type != FieldTypeString {
				return nil, fmt.Errorf("config schema field %q with location_role=%q must have type string, got %q", f.Key, f.LocationRole, f.Type)
			}
			if cs.hasEndpoint {
				return nil, fmt.Errorf("config schema declares multiple endpoint location_role fields (duplicate %q)", f.Key)
			}
			cs.declaredLocationRoles = true
			cs.hasEndpoint = true
			cs.endpointField = f
		case LocationRoleContainer:
			switch f.Type {
			case FieldTypeString, FieldTypeEnum, FieldTypeInteger, FieldTypeBoolean:
			default:
				return nil, fmt.Errorf("config schema field %q with location_role=%q must have scalar type (string/enum/integer/boolean), got %q", f.Key, f.LocationRole, f.Type)
			}
			cs.declaredLocationRoles = true
			cs.containerFields = append(cs.containerFields, f)
			cs.containerKeys = append(cs.containerKeys, f.Key)
		case LocationRolePrefix:
			if f.Type != FieldTypeString {
				return nil, fmt.Errorf("config schema field %q with location_role=%q must have type string, got %q", f.Key, f.LocationRole, f.Type)
			}
			if cs.hasPrefix {
				return nil, fmt.Errorf("config schema declares multiple prefix location_role fields (duplicate %q)", f.Key)
			}
			cs.declaredLocationRoles = true
			cs.hasPrefix = true
			cs.prefixField = f
		default:
			return nil, fmt.Errorf("config schema field %q has unsupported location_role %q", f.Key, f.LocationRole)
		}

		if err := validateFieldValidation(f, cs); err != nil {
			return nil, err
		}

		if f.Default != nil {
			if err := validateFieldDefault(cs, f); err != nil {
				return nil, err
			}
		}

		if f.UI != nil {
			f.UI.Group = strings.TrimSpace(f.UI.Group)
			if f.UI.Group != "" {
				if _, ok := groupIDs[f.UI.Group]; !ok {
					return nil, fmt.Errorf("config schema field %q references unknown ui.group %q", f.Key, f.UI.Group)
				}
			}
			if err := validateTextLimits("field "+f.Key, f.UI.Label, f.UI.Placeholder, f.UI.Description); err != nil {
				return nil, err
			}
		}

		cs.fieldsByKey[lowerKey] = f

		if f.Secret {
			for _, k := range group {
				lk := strings.ToLower(k)
				cs.secretSet[lk] = struct{}{}
				secretKeys = append(secretKeys, lk)
			}
		}
		if f.Managed == ManagedOAuth {
			for _, k := range group {
				lk := strings.ToLower(k)
				cs.managedSet[lk] = struct{}{}
				managedKeys = append(managedKeys, lk)
			}
		}
	}

	if err := validateAndCompileLocationContract(&sc, cs); err != nil {
		return nil, err
	}

	// 第二遍校验 ui.visible_when（要求引用已定义的非托管字段、禁止自引用、eq 必须为标量、eq/not_empty 至少一项）。
	for i := range sc.Fields {
		f := &sc.Fields[i]
		if f.UI == nil || f.UI.VisibleWhen == nil {
			continue
		}
		vw := f.UI.VisibleWhen
		target := strings.TrimSpace(vw.Field)
		if target == "" {
			return nil, fmt.Errorf("config schema field %q ui.visible_when.field is required", f.Key)
		}
		if strings.EqualFold(target, f.Key) {
			return nil, fmt.Errorf("config schema field %q ui.visible_when cannot reference itself", f.Key)
		}
		targetField, ok := cs.fieldsByKey[strings.ToLower(target)]
		if !ok {
			return nil, fmt.Errorf("config schema field %q ui.visible_when references unknown field %q", f.Key, target)
		}
		if targetField.Managed == ManagedOAuth {
			return nil, fmt.Errorf("config schema field %q ui.visible_when cannot reference managed field %q", f.Key, target)
		}
		if vw.Eq == nil && vw.NotEmpty == nil {
			return nil, fmt.Errorf("config schema field %q ui.visible_when must specify eq or not_empty", f.Key)
		}
		if vw.Eq != nil && !isScalarJSONValue(vw.Eq) {
			return nil, fmt.Errorf("config schema field %q ui.visible_when.eq must be a scalar value", f.Key)
		}
	}

	cs.Schema = sc
	cs.secretKeys = normalizeKeyList(secretKeys)
	cs.managedKeys = normalizeKeyList(managedKeys)
	return cs, nil
}

// LoadFromPackage 安全读取并解析插件包内的 config_schema 文件。
// 校验相对路径不越界、逐级 Lstat 拒绝符号链接/重解析点、限制文件体积 ≤ MaxSchemaBytes。
func LoadFromPackage(pkgDir, relPath, expectedDriverType string) (*CompiledSchema, error) {
	raw, err := ReadPackageSchemaBytes(pkgDir, relPath)
	if err != nil {
		return nil, err
	}
	return Parse(raw, expectedDriverType)
}

// ReadPackageSchemaBytes 安全读取插件包内 config_schema 文件的原始 UTF-8 字节（用于快速摘要核对）。
func ReadPackageSchemaBytes(pkgDir, relPath string) ([]byte, error) {
	relPath = strings.TrimSpace(relPath)
	if relPath == "" {
		return nil, errors.New("config schema path is empty")
	}
	if filepath.IsAbs(relPath) {
		return nil, fmt.Errorf("config schema path %q must be relative", relPath)
	}
	absBase, err := filepath.Abs(pkgDir)
	if err != nil {
		return nil, fmt.Errorf("resolve package dir: %w", err)
	}
	cleanRel := filepath.Clean(relPath)
	if cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(os.PathSeparator)) {
		return nil, fmt.Errorf("config schema path %q escapes package directory", relPath)
	}
	target, err := filepath.Abs(filepath.Join(absBase, cleanRel))
	if err != nil {
		return nil, fmt.Errorf("resolve config schema path: %w", err)
	}
	diff, err := filepath.Rel(absBase, target)
	if err != nil {
		return nil, fmt.Errorf("check config schema path: %w", err)
	}
	if diff == ".." || strings.HasPrefix(diff, ".."+string(os.PathSeparator)) {
		return nil, fmt.Errorf("config schema path %q escapes package directory", relPath)
	}

	// 逐级检查路径段，禁止任何符号链接或 Windows 重解析点。
	cur := absBase
	parts := strings.Split(diff, string(os.PathSeparator))
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		info, lerr := os.Lstat(cur)
		if lerr != nil {
			return nil, fmt.Errorf("stat config schema %q: %w", relPath, lerr)
		}
		if info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 {
			return nil, fmt.Errorf("config schema path %q must not contain symlink or reparse point", relPath)
		}
	}

	info, err := os.Lstat(target)
	if err != nil {
		return nil, fmt.Errorf("stat config schema %q: %w", relPath, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("config schema %q must be a regular file", relPath)
	}
	if info.Size() > MaxSchemaBytes {
		return nil, fmt.Errorf("config schema %q exceeds max size %d bytes", relPath, MaxSchemaBytes)
	}

	f, err := os.Open(target)
	if err != nil {
		return nil, fmt.Errorf("open config schema %q: %w", relPath, err)
	}
	defer f.Close()

	raw, err := io.ReadAll(io.LimitReader(f, MaxSchemaBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read config schema %q: %w", relPath, err)
	}
	if len(raw) > MaxSchemaBytes {
		return nil, fmt.Errorf("config schema %q exceeds max size %d bytes", relPath, MaxSchemaBytes)
	}
	return raw, nil
}

// RootSupported 返回驱动是否支持配置顶层 Root（未声明时缺省 true）。
func (s *CompiledSchema) RootSupported() bool {
	if s == nil || s.Schema.Root == nil || s.Schema.Root.Supported == nil {
		return true
	}
	return *s.Schema.Root.Supported
}

// RootRequired 返回驱动顶层 Root 是否必填。
func (s *CompiledSchema) RootRequired() bool {
	if s == nil || s.Schema.Root == nil {
		return false
	}
	return s.Schema.Root.Required
}

// CanonicalKey 将键名或别名映射为规范键名（大小写不敏感）。
func (s *CompiledSchema) CanonicalKey(key string) (string, bool) {
	if s == nil {
		return strings.TrimSpace(key), false
	}
	lk := strings.ToLower(strings.TrimSpace(key))
	if canonical, ok := s.aliasToCanonical[lk]; ok {
		return canonical, true
	}
	return strings.TrimSpace(key), false
}

// AliasGroup 返回指定规范键的有序别名组 [canonical, alias1, alias2, ...]（按 Schema 声明顺序）。
func (s *CompiledSchema) AliasGroup(key string) []string {
	if s == nil {
		return nil
	}
	canonical, ok := s.CanonicalKey(key)
	if !ok {
		return nil
	}
	grp := s.aliasGroups[canonical]
	if len(grp) == 0 {
		return nil
	}
	out := make([]string, len(grp))
	copy(out, grp)
	return out
}

// Field 按规范键或别名查找字段定义。
func (s *CompiledSchema) Field(key string) (*SchemaField, bool) {
	if s == nil {
		return nil, false
	}
	canonical, ok := s.CanonicalKey(key)
	if !ok {
		return nil, false
	}
	f, ok := s.fieldsByKey[strings.ToLower(canonical)]
	return f, ok
}

// IsDeclared 报告键名（含别名）是否在 Schema 中声明。
func (s *CompiledSchema) IsDeclared(key string) bool {
	_, ok := s.CanonicalKey(key)
	return ok
}

// IsSecret 报告键名（含别名）是否被声明为静态敏感字段。
func (s *CompiledSchema) IsSecret(key string) bool {
	if s == nil {
		return false
	}
	_, ok := s.secretSet[strings.ToLower(strings.TrimSpace(key))]
	return ok
}

// IsManagedOAuth 报告键名（含别名）是否被声明为 OAuth 运行时托管字段。
func (s *CompiledSchema) IsManagedOAuth(key string) bool {
	if s == nil {
		return false
	}
	_, ok := s.managedSet[strings.ToLower(strings.TrimSpace(key))]
	return ok
}

// SecretKeys 返回所有静态敏感键及其全部别名（已排序去重小写）。
func (s *CompiledSchema) SecretKeys() []string {
	if s == nil || len(s.secretKeys) == 0 {
		return nil
	}
	out := make([]string, len(s.secretKeys))
	copy(out, s.secretKeys)
	return out
}

// ManagedKeys 返回所有托管键及其全部别名（已排序去重小写）。
func (s *CompiledSchema) ManagedKeys() []string {
	if s == nil || len(s.managedKeys) == 0 {
		return nil
	}
	out := make([]string, len(s.managedKeys))
	copy(out, s.managedKeys)
	return out
}

// ProtectionSnapshot 导出供 Catalog 与驱动实例持久化的保护分类快照。
func (s *CompiledSchema) ProtectionSnapshot(pluginID string) FieldProtectionSnapshot {
	if s == nil {
		return FieldProtectionSnapshot{}
	}
	return FieldProtectionSnapshot{
		SourcePluginID:     strings.TrimSpace(pluginID),
		SourceSchemaSHA256: s.SHA256,
		SecretKeys:         s.SecretKeys(),
		ManagedKeys:        s.ManagedKeys(),
	}
}

// 位置角色只读访问器（供 backend_location 第三方驱动位置推导使用）。
func (s *CompiledSchema) HasDeclaredLocationRoles() bool { return s != nil && s.declaredLocationRoles }
func (s *CompiledSchema) HasEndpointRole() bool          { return s != nil && s.hasEndpoint }
func (s *CompiledSchema) HasPrefixRole() bool            { return s != nil && s.hasPrefix }
func (s *CompiledSchema) EndpointField() *SchemaField    { if s == nil { return nil }; return s.endpointField }
func (s *CompiledSchema) PrefixField() *SchemaField      { if s == nil { return nil }; return s.prefixField }
func (s *CompiledSchema) ContainerFields() []*SchemaField {
	if s == nil || len(s.containerFields) == 0 {
		return nil
	}
	out := make([]*SchemaField, len(s.containerFields))
	copy(out, s.containerFields)
	return out
}
func (s *CompiledSchema) ContainerKeys() []string {
	if s == nil || len(s.containerKeys) == 0 {
		return nil
	}
	out := make([]string, len(s.containerKeys))
	copy(out, s.containerKeys)
	return out
}

// CheckSubmittedConflicts 在合并前按字典序确定性检测同一次提交中指向同一规范键（含大小写重复或别名）的冲突值。
// 即使其中一方为空串或掩码，只要值不完全相等就拒绝。
func (s *CompiledSchema) CheckSubmittedConflicts(submitted map[string]any) *SchemaValidationError {
	if len(submitted) <= 1 {
		return nil
	}
	keys := make([]string, 0, len(submitted))
	for k := range submitted {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	type seenEntry struct {
		rawKey string
		val    any
	}
	seen := make(map[string]seenEntry, len(keys))
	for _, rawKey := range keys {
		val := submitted[rawKey]
		groupKey := strings.ToLower(strings.TrimSpace(rawKey))
		displayKey := groupKey
		if s != nil {
			if canonical, ok := s.CanonicalKey(rawKey); ok {
				groupKey = strings.ToLower(canonical)
				displayKey = canonical
			}
		}
		if prev, exists := seen[groupKey]; exists {
			if !valuesEqualForConflict(prev.val, val) {
				return &SchemaValidationError{
					Field:  "settings." + displayKey,
					Rule:   "alias_conflict",
					Detail: fmt.Sprintf("conflicting values submitted for %q and %q", prev.rawKey, rawKey),
				}
			}
			continue
		}
		seen[groupKey] = seenEntry{rawKey: rawKey, val: val}
	}
	return nil
}

// CoerceValue 按字段类型将单个配置值转换为强类型 Go 值（string / int64 / float64 / bool / []string）。
func (s *CompiledSchema) CoerceValue(field *SchemaField, raw any) (any, *SchemaValidationError) {
	if field == nil {
		return raw, nil
	}
	fieldPath := "settings." + field.Key
	switch field.Type {
	case FieldTypeString, FieldTypeEnum:
		str, ok := raw.(string)
		if !ok {
			return nil, &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "type",
				Detail: fmt.Sprintf("%s must be a string", field.Key),
			}
		}
		return str, nil

	case FieldTypeBoolean:
		switch v := raw.(type) {
		case bool:
			return v, nil
		case string:
			switch strings.ToLower(strings.TrimSpace(v)) {
			case "1", "true", "yes", "on":
				return true, nil
			case "0", "false", "no", "off":
				return false, nil
			default:
				return nil, &SchemaValidationError{
					Field:  fieldPath,
					Rule:   "type",
					Detail: fmt.Sprintf("%s must be a boolean, got %q", field.Key, v),
				}
			}
		default:
			return nil, &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "type",
				Detail: fmt.Sprintf("%s must be a boolean", field.Key),
			}
		}

	case FieldTypeInteger:
		v, ok := coerceInt64(raw)
		if !ok {
			return nil, &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "type",
				Detail: fmt.Sprintf("%s must be an integer", field.Key),
			}
		}
		return v, nil

	case FieldTypeNumber:
		v, ok := coerceFloat64(raw)
		if !ok {
			return nil, &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "type",
				Detail: fmt.Sprintf("%s must be a finite number", field.Key),
			}
		}
		return v, nil

	case FieldTypeStringArray:
		arr, ok := coerceStringArray(raw)
		if !ok {
			return nil, &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "type",
				Detail: fmt.Sprintf("%s must be a JSON string array (e.g. [\"a\",\"b\"])", field.Key),
			}
		}
		return arr, nil

	default:
		return raw, nil
	}
}

// CoerceAndValidate 校验顶层 Root 约束，并对 userSettings 执行确定性类型转换与字段前置校验。
// 不自动回填 default；未在 Schema 中声明的扩展键保持原样透传；managed=oauth 字段跳过用户必填检查。
func (s *CompiledSchema) CoerceAndValidate(root string, userSettings map[string]any) (map[string]any, *SchemaValidationError) {
	if s == nil {
		out := make(map[string]any, len(userSettings))
		for k, v := range userSettings {
			out[k] = v
		}
		return out, nil
	}

	trimmedRoot := strings.TrimSpace(root)
	if !s.RootSupported() && trimmedRoot != "" {
		return nil, &SchemaValidationError{
			Field:  "root",
			Rule:   "unsupported",
			Detail: fmt.Sprintf("driver type %q does not support root", s.DriverType),
		}
	}
	if s.RootRequired() && trimmedRoot == "" {
		return nil, &SchemaValidationError{
			Field:  "root",
			Rule:   "required",
			Detail: fmt.Sprintf("driver type %q requires root", s.DriverType),
		}
	}

	out := make(map[string]any, len(userSettings))
	for k, v := range userSettings {
		out[k] = v
	}

	for i := range s.Schema.Fields {
		f := &s.Schema.Fields[i]
		if f.Managed == ManagedOAuth {
			continue
		}
		fieldPath := "settings." + f.Key

		// 按规范键与别名顺序定位值（通常合并后已归一到规范键，这里对直接传入未归一历史配置也做兼容查找）。
		foundKey, rawVal, exists := lookupFieldValue(out, s.aliasGroups[f.Key])
		if !exists || rawVal == nil {
			if f.Required {
				return nil, &SchemaValidationError{
					Field:  fieldPath,
					Rule:   "required",
					Detail: fmt.Sprintf("%s is required", f.Key),
				}
			}
			continue
		}
		// 历史配置可能残留可选非字符串、非敏感字段的空串 ""；按未设置清理，避免局部编辑其他字段时被阻塞。
		if !f.Required && !f.Secret && f.Type != FieldTypeString {
			if str, isStr := rawVal.(string); isStr && strings.TrimSpace(str) == "" {
				delete(out, foundKey)
				continue
			}
		}

		coerced, cerr := s.CoerceValue(f, rawVal)
		if cerr != nil {
			return nil, cerr
		}

		// 字符串/枚举空串不满足必填。
		if f.Required {
			if str, isStr := coerced.(string); isStr && strings.TrimSpace(str) == "" {
				return nil, &SchemaValidationError{
					Field:  fieldPath,
					Rule:   "required",
					Detail: fmt.Sprintf("%s is required", f.Key),
				}
			}
		}

		if verr := s.validateFieldValue(f, coerced); verr != nil {
			return nil, verr
		}

		// 若原键名与规范键不同则保持原键更新类型，避免意外激活未修改旧键名；规范键直接回写强类型值。
		out[foundKey] = coerced
	}
	return out, nil
}

func (s *CompiledSchema) validateFieldValue(f *SchemaField, val any) *SchemaValidationError {
	fieldPath := "settings." + f.Key
	v := f.Validation

	switch f.Type {
	case FieldTypeEnum:
		str := val.(string)
		if _, ok := s.enumSets[f.Key][str]; !ok {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "enum",
				Detail: fmt.Sprintf("%s must be one of the allowed enum values", f.Key),
			}
		}
		return nil

	case FieldTypeString:
		str := val.(string)
		if v == nil || (!f.Required && str == "") {
			return nil
		}
		runeLen := utf8.RuneCountInString(str)
		if v.MinLength != nil && runeLen < *v.MinLength {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "min_length",
				Detail: fmt.Sprintf("%s length must be >= %d", f.Key, *v.MinLength),
			}
		}
		if v.MaxLength != nil && runeLen > *v.MaxLength {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "max_length",
				Detail: fmt.Sprintf("%s length must be <= %d", f.Key, *v.MaxLength),
			}
		}
		if re, ok := s.regexes[f.Key]; ok && !re.MatchString(str) {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "pattern",
				Detail: fmt.Sprintf("%s does not match required pattern", f.Key),
			}
		}
		if v.Format != "" && strings.TrimSpace(str) != "" {
			if err := validateStringFormat(v.Format, str); err != nil {
				return &SchemaValidationError{
					Field:  fieldPath,
					Rule:   "format",
					Detail: fmt.Sprintf("%s %v", f.Key, err),
				}
			}
		}
		return nil

	case FieldTypeInteger:
		n := val.(int64)
		if v == nil {
			return nil
		}
		if v.Min != nil && float64(n) < *v.Min {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "min",
				Detail: fmt.Sprintf("%s must be >= %g", f.Key, *v.Min),
			}
		}
		if v.Max != nil && float64(n) > *v.Max {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "max",
				Detail: fmt.Sprintf("%s must be <= %g", f.Key, *v.Max),
			}
		}
		if v.MultipleOf != nil && *v.MultipleOf > 0 && n%*v.MultipleOf != 0 {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "multiple_of",
				Detail: fmt.Sprintf("%s must be a multiple of %d", f.Key, *v.MultipleOf),
			}
		}
		return nil

	case FieldTypeNumber:
		n := val.(float64)
		if v == nil {
			return nil
		}
		if v.Min != nil && n < *v.Min {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "min",
				Detail: fmt.Sprintf("%s must be >= %g", f.Key, *v.Min),
			}
		}
		if v.Max != nil && n > *v.Max {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "max",
				Detail: fmt.Sprintf("%s must be <= %g", f.Key, *v.Max),
			}
		}
		return nil

	case FieldTypeStringArray:
		arr := val.([]string)
		if v == nil {
			return nil
		}
		if v.MinLength != nil && len(arr) < *v.MinLength {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "min_length",
				Detail: fmt.Sprintf("%s must contain at least %d items", f.Key, *v.MinLength),
			}
		}
		if v.MaxLength != nil && len(arr) > *v.MaxLength {
			return &SchemaValidationError{
				Field:  fieldPath,
				Rule:   "max_length",
				Detail: fmt.Sprintf("%s must contain at most %d items", f.Key, *v.MaxLength),
			}
		}
		return nil

	default:
		return nil
	}
}

func validateFieldValidation(f *SchemaField, cs *CompiledSchema) error {
	v := f.Validation
	if f.Type == FieldTypeEnum {
		if v == nil || len(v.EnumOptions) == 0 {
			return fmt.Errorf("config schema enum field %q requires validation.enum_options", f.Key)
		}
	}
	if v == nil {
		return nil
	}
	if v.Min != nil && v.Max != nil && *v.Min > *v.Max {
		return fmt.Errorf("config schema field %q validation.min > max", f.Key)
	}
	if v.MultipleOf != nil && *v.MultipleOf <= 0 {
		return fmt.Errorf("config schema field %q validation.multiple_of must be > 0", f.Key)
	}
	if v.MinLength != nil && *v.MinLength < 0 {
		return fmt.Errorf("config schema field %q validation.min_length must be >= 0", f.Key)
	}
	if v.MaxLength != nil && *v.MaxLength < 0 {
		return fmt.Errorf("config schema field %q validation.max_length must be >= 0", f.Key)
	}
	if v.MinLength != nil && v.MaxLength != nil && *v.MinLength > *v.MaxLength {
		return fmt.Errorf("config schema field %q validation.min_length > max_length", f.Key)
	}
	if v.Pattern != "" {
		if len(v.Pattern) > MaxPatternBytes {
			return fmt.Errorf("config schema field %q validation.pattern exceeds %d bytes", f.Key, MaxPatternBytes)
		}
		re, err := regexp.Compile(v.Pattern)
		if err != nil {
			return fmt.Errorf("config schema field %q invalid RE2 pattern: %w", f.Key, err)
		}
		cs.regexes[f.Key] = re
	}
	v.Format = strings.ToLower(strings.TrimSpace(v.Format))
	switch v.Format {
	case "", "url", "uri", "hostname":
	default:
		return fmt.Errorf("config schema field %q unsupported validation.format %q", f.Key, v.Format)
	}
	if len(v.EnumOptions) > MaxEnumOptions {
		return fmt.Errorf("config schema field %q enum_options exceed limit %d", f.Key, MaxEnumOptions)
	}
	if len(v.EnumOptions) > 0 {
		set := make(map[string]struct{}, len(v.EnumOptions))
		for i := range v.EnumOptions {
			opt := &v.EnumOptions[i]
			if strings.TrimSpace(opt.Value) == "" {
				return fmt.Errorf("config schema field %q enum_options[%d].value is empty", f.Key, i)
			}
			if len(opt.Label) > MaxLabelBytes {
				return fmt.Errorf("config schema field %q enum_options[%d].label exceeds %d bytes", f.Key, i, MaxLabelBytes)
			}
			if _, dup := set[opt.Value]; dup {
				return fmt.Errorf("config schema field %q duplicate enum option %q", f.Key, opt.Value)
			}
			set[opt.Value] = struct{}{}
		}
		cs.enumSets[f.Key] = set
	}
	return nil
}

func validateTextLimits(scope, label, placeholder, desc string) error {
	if len(label) > MaxLabelBytes {
		return fmt.Errorf("config schema %s label exceeds %d bytes", scope, MaxLabelBytes)
	}
	if len(placeholder) > MaxLabelBytes {
		return fmt.Errorf("config schema %s placeholder exceeds %d bytes", scope, MaxLabelBytes)
	}
	if len(desc) > MaxDescriptionBytes {
		return fmt.Errorf("config schema %s description exceeds %d bytes", scope, MaxDescriptionBytes)
	}
	return nil
}

func validateStringFormat(format, val string) error {
	switch format {
	case "url":
		u, err := url.Parse(val)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return errors.New("must be a valid URL with scheme and host")
		}
		scheme := strings.ToLower(u.Scheme)
		if scheme != "http" && scheme != "https" {
			return errors.New("URL scheme must be http or https")
		}
		return nil
	case "uri":
		u, err := url.Parse(val)
		if err != nil || u.Scheme == "" {
			return errors.New("must be a valid URI with scheme")
		}
		return nil
	case "hostname":
		if strings.ContainsAny(val, " \t\r\n/:") || strings.TrimSpace(val) == "" {
			return errors.New("must be a valid hostname")
		}
		return nil
	default:
		return nil
	}
}

func isValidDriverTypeToken(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 0 {
			if !(c >= 'a' && c <= 'z') {
				return false
			}
			continue
		}
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func isValidFieldKey(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if i == 0 {
			if !(c >= 'a' && c <= 'z') {
				return false
			}
			continue
		}
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

func isScalarJSONValue(v any) bool {
	switch v.(type) {
	case string, bool, int, int64, float64:
		return true
	default:
		return false
	}
}

func validateFieldDefault(cs *CompiledSchema, f *SchemaField) error {
	switch f.Type {
	case FieldTypeString, FieldTypeEnum:
		if _, ok := f.Default.(string); !ok {
			return fmt.Errorf("config schema field %q default must be a string", f.Key)
		}
	case FieldTypeBoolean:
		if _, ok := f.Default.(bool); !ok {
			return fmt.Errorf("config schema field %q default must be a boolean", f.Key)
		}
	case FieldTypeInteger, FieldTypeNumber:
		switch f.Default.(type) {
		case int, int64, float64:
		default:
			return fmt.Errorf("config schema field %q default must be a number", f.Key)
		}
	case FieldTypeStringArray:
		switch f.Default.(type) {
		case []string, []any:
		default:
			return fmt.Errorf("config schema field %q default must be a string array", f.Key)
		}
	}
	coerced, cerr := cs.CoerceValue(f, f.Default)
	if cerr != nil {
		return fmt.Errorf("config schema field %q default invalid: %s", f.Key, cerr.Detail)
	}
	if verr := cs.validateFieldValue(f, coerced); verr != nil {
		return fmt.Errorf("config schema field %q default invalid: %s", f.Key, verr.Detail)
	}
	return nil
}

func normalizeKeyList(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, item := range in {
		s := strings.ToLower(strings.TrimSpace(item))
		if s == "" {
			continue
		}
		out = append(out, s)
	}
	if len(out) == 0 {
		return nil
	}
	sort.Strings(out)
	return slices.Compact(out)
}

func lookupFieldValue(settings map[string]any, orderedKeys []string) (string, any, bool) {
	if len(settings) == 0 || len(orderedKeys) == 0 {
		return "", nil, false
	}
	foldedKey := make(map[string]string, len(settings))
	for k := range settings {
		lk := strings.ToLower(strings.TrimSpace(k))
		if _, exists := foldedKey[lk]; !exists {
			foldedKey[lk] = k
		}
	}
	for _, candidate := range orderedKeys {
		if origKey, ok := foldedKey[strings.ToLower(candidate)]; ok {
			return origKey, settings[origKey], true
		}
	}
	return "", nil, false
}

func coerceInt64(raw any) (int64, bool) {
	switch v := raw.(type) {
	case int:
		return int64(v), true
	case int8:
		return int64(v), true
	case int16:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case uint:
		if uint64(v) > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	case uint8:
		return int64(v), true
	case uint16:
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint64:
		if v > math.MaxInt64 {
			return 0, false
		}
		return int64(v), true
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v || v < math.MinInt64 || v > float64(math.MaxInt64) {
			return 0, false
		}
		return int64(v), true
	case json.Number:
		n, err := v.Int64()
		return n, err == nil
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return 0, false
		}
		n, err := strconv.ParseInt(s, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func coerceFloat64(raw any) (float64, bool) {
	switch v := raw.(type) {
	case float32:
		f := float64(v)
		return f, !math.IsNaN(f) && !math.IsInf(f, 0)
	case float64:
		return v, !math.IsNaN(v) && !math.IsInf(v, 0)
	case int:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint64:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(s, 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	default:
		return 0, false
	}
}

func coerceStringArray(raw any) ([]string, bool) {
	switch v := raw.(type) {
	case []string:
		out := make([]string, len(v))
		copy(out, v)
		return out, true
	case []any:
		out := make([]string, len(v))
		for i, item := range v {
			s, ok := item.(string)
			if !ok {
				return nil, false
			}
			out[i] = s
		}
		return out, true
	case string:
		s := strings.TrimSpace(v)
		if s == "" || !strings.HasPrefix(s, "[") {
			return nil, false
		}
		var parsed []any
		dec := json.NewDecoder(strings.NewReader(s))
		if err := dec.Decode(&parsed); err != nil {
			return nil, false
		}
		var trailing any
		if err := dec.Decode(&trailing); err != io.EOF {
			return nil, false
		}
		if parsed == nil {
			return nil, false
		}
		out := make([]string, len(parsed))
		for i, item := range parsed {
			str, ok := item.(string)
			if !ok {
				return nil, false
			}
			out[i] = str
		}
		return out, true
	default:
		return nil, false
	}
}

func valuesEqualForConflict(a, b any) bool {
	if sa, ok := a.(string); ok {
		if sb, ok := b.(string); ok {
			return sa == sb
		}
	}
	return reflect.DeepEqual(a, b)
}
