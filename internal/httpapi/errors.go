package httpapi

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/muxi-Infra/MAgent-server/internal/chat"
	"github.com/muxi-Infra/MAgent-server/internal/runtimehost"
	"github.com/muxi-Infra/MAgent-server/internal/sessionmgr"
	metastore "github.com/muxi-Infra/MAgent-server/internal/store"
)

type errorEnvelope struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
}

func writeJSONError(c *gin.Context, status int, code, message string) {
	c.AbortWithStatusJSON(status, errorEnvelope{
		Error: errorBody{
			Code:      code,
			Message:   message,
			RequestID: RequestIDFromGin(c),
		},
	})
}

func writeServiceError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, chat.ErrInvalidInput), errors.Is(err, sessionmgr.ErrInvalidConversationID):
		writeJSONError(c, http.StatusBadRequest, "invalid_input", err.Error())
	case errors.Is(err, runtimehost.ErrProfileNotFound):
		writeJSONError(c, http.StatusBadRequest, "profile_not_found", err.Error())
	case errors.Is(err, sessionmgr.ErrNotFound), errors.Is(err, metastore.ErrNotFound):
		writeJSONError(c, http.StatusNotFound, "conversation_not_found", "conversation not found")
	case errors.Is(err, sessionmgr.ErrSessionBusy):
		writeJSONError(c, http.StatusConflict, "session_busy", "conversation is currently streaming; wait for completion or stop the active run")
	case errors.Is(err, sessionmgr.ErrRateLimited):
		writeJSONError(c, http.StatusTooManyRequests, "rate_limited", "concurrent streaming run limit exceeded")
	case errors.Is(err, sessionmgr.ErrSessionLocked):
		writeJSONError(c, http.StatusServiceUnavailable, "session_locked", "conversation store is temporarily locked; please retry")
	default:
		writeJSONError(c, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}
