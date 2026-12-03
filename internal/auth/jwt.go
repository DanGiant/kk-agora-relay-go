package auth

import (
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
)

var (
	ErrEmptyToken   = errors.New("empty access token")
	ErrInvalidToken = errors.New("invalid gateway jwt token")
	ErrMissingClaim = errors.New("missing channelId or uid in gateway jwt")
)

// GatewayClaims H5 客户端持有的网关接入票据（绝不包含任何声网密钥与声网 Token）
type GatewayClaims struct {
	ChannelID      string `json:"channelId"`
	UID            string `json:"uid"`
	CanPublish     bool   `json:"canPublish"`
	CanSubscribe   bool   `json:"canSubscribe"`
	CanPublishData bool   `json:"canPublishData"`
	AudioMixMode   bool   `json:"audioMixMode,omitempty"`
	jwt.RegisteredClaims
}

// VerifyGatewayJWT 校验网关签发的短期 JWT 票据
func VerifyGatewayJWT(tokenStr, secret string) (*GatewayClaims, error) {
	if tokenStr == "" {
		return nil, ErrEmptyToken
	}
	claims := &GatewayClaims{}
	token, err := jwt.ParseWithClaims(tokenStr, claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return []byte(secret), nil
	})
	if err != nil || !token.Valid {
		return nil, fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}
	if claims.ChannelID == "" || claims.UID == "" {
		return nil, ErrMissingClaim
	}
	return claims, nil
}

// SignGatewayJWT 生成网关接入票据（供业务鉴权中心集成及本地联调使用）
func SignGatewayJWT(claims GatewayClaims, secret string, ttl time.Duration) (string, error) {
	now := time.Now()
	if claims.ExpiresAt == nil {
		claims.ExpiresAt = jwt.NewNumericDate(now.Add(ttl))
	}
	if claims.IssuedAt == nil {
		claims.IssuedAt = jwt.NewNumericDate(now)
	}
	t := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return t.SignedString([]byte(secret))
}

// BuildTURNCredentials 生成标准 coturn 临时动态 HMAC-SHA1 凭证 (use-auth-secret)
func BuildTURNCredentials(urls []string, sharedKey, uid string, ttl time.Duration) []protocol.ICEServer {
	if len(urls) == 0 {
		return nil
	}
	if sharedKey == "" {
		return []protocol.ICEServer{{URLs: urls}}
	}
	if ttl <= 0 {
		ttl = 12 * time.Hour
	}
	expiry := time.Now().Add(ttl).Unix()
	username := fmt.Sprintf("%d:%s", expiry, uid)
	mac := hmac.New(sha1.New, []byte(sharedKey))
	_, _ = mac.Write([]byte(username))
	credential := base64.StdEncoding.EncodeToString(mac.Sum(nil))

	return []protocol.ICEServer{
		{
			URLs:       urls,
			Username:   username,
			Credential: credential,
		},
	}
}
