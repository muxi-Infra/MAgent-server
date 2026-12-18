package auth

import (
	"context"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/muxi-Infra/MAgent-server/internal/config"
)

const (
	HeaderUserID    = "X-User-ID"
	HeaderChannel   = "X-Channel"
	HeaderStudentID = "X-Student-ID"

	DefaultChannel = "web"

	ginIdentityKey = "magent.auth.identity"
)

type ctxKey struct{}

// Identity represents the authenticated multi-channel caller identity.
// It is injected into request contexts and flows through session.Prompt into
// SystemPromptBuilder, GetAPIKey, and future agent tools.
type Identity struct {
	Channel   string
	UserID    string
	StudentID string

	isolateChannel bool
}

// OwnerKey returns the isolation key used to scope conversation ownership.
func (id Identity) OwnerKey() string {
	if id.isolateChannel && id.Channel != "" {
		return id.Channel + ":" + id.UserID
	}
	return id.UserID
}

// WithIdentity returns a child context carrying the given caller Identity.
func WithIdentity(ctx context.Context, id Identity) context.Context {
	return context.WithValue(ctx, ctxKey{}, id)
}

// FromContext retrieves the caller Identity from ctx.
func FromContext(ctx context.Context) (Identity, bool) {
	if ctx == nil {
		return Identity{}, false
	}
	id, ok := ctx.Value(ctxKey{}).(Identity)
	return id, ok
}

// FromGin retrieves the caller Identity from a Gin context.
func FromGin(c *gin.Context) (Identity, bool) {
	if c == nil {
		return Identity{}, false
	}
	if v, ok := c.Get(ginIdentityKey); ok {
		if id, ok := v.(Identity); ok {
			return id, true
		}
	}
	return FromContext(c.Request.Context())
}

// UnauthorizedHandler writes an authentication error response in the API's standard format.
type UnauthorizedHandler func(c *gin.Context, message string)

// Middleware resolves caller Identity according to cfg.Mode and injects it
// into both Gin context and c.Request.Context().
func Middleware(cfg config.AuthConfig, onUnauthorized UnauthorizedHandler) gin.HandlerFunc {
	mode := strings.TrimSpace(cfg.Mode)
	defaultUser := strings.TrimSpace(cfg.DefaultDevUser)

	return func(c *gin.Context) {
		var (
			id  Identity
			err string
		)

		switch mode {
		case "dev_header":
			userID := strings.TrimSpace(c.GetHeader(HeaderUserID))
			if userID == "" {
				userID = defaultUser
			}
			if userID == "" {
				err = "missing X-User-ID header"
			} else {
				channel := strings.TrimSpace(c.GetHeader(HeaderChannel))
				if channel == "" {
					channel = DefaultChannel
				}
				id = Identity{
					Channel:        channel,
					UserID:         userID,
					StudentID:      strings.TrimSpace(c.GetHeader(HeaderStudentID)),
					isolateChannel: cfg.IsolateChannels,
				}
			}
		default:
			err = "unsupported authentication mode"
		}

		if err != "" {
			if onUnauthorized != nil {
				onUnauthorized(c, err)
			} else {
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
					"error": gin.H{
						"code":    "unauthorized",
						"message": err,
					},
				})
			}
			return
		}

		c.Set(ginIdentityKey, id)
		c.Request = c.Request.WithContext(WithIdentity(c.Request.Context(), id))
		c.Next()
	}
}
