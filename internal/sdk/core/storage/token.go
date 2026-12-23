package storage

// TokenSnapshot 是一次 OAuth 令牌刷新后的结果。
//
// 放在 core 层是为了把「刷新」与「落盘」解耦：驱动负责用 refresh_token 换新令牌，
// 上层通过 Options.TokenPersister 提供写回配置的实现。双方因此都不需要
// 反向 import 对方（core 不能 import config）。
type TokenSnapshot struct {
	AccessToken    string
	RefreshToken   string
	ExpiresIn      int
	ExtExpiresIn   int
	TokenType      string
	AcquiredAtUnix int64
	// Extra 保存 Schema 中声明 managed:"oauth" 的扩展字段。
	Extra map[string]string
}

// TokenPersister 接收一次刷新成功后的令牌。
//
// 实现必须把令牌写回**发起刷新的那个驱动实例**：同一个类型可以配置多个实例，
// 写错实例会让另一个盘拿到不属于它的凭据。
type TokenPersister func(TokenSnapshot)
