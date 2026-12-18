package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/muxi-Infra/MAgent-server/internal/auth"
	"github.com/muxi-Infra/MAgent-server/internal/chat"
	"github.com/muxi-Infra/MAgent-server/internal/config"
)

// NewRouter builds the Gin engine exposing all /api/v1 endpoints defined in contracts/api-spec.md.
func NewRouter(cfg config.Config, svc *chat.Service) *gin.Engine {
	r := gin.New()
	r.Use(RequestIDMiddleware())
	r.Use(RecoveryMiddleware())
	r.Use(CORSMiddleware(cfg.Server.CORSAllowOrigins))

	h := &handler{svc: svc}

	v1 := r.Group("/api/v1")
	{
		// Public endpoints (no caller identity required)
		v1.GET("/healthz", h.healthz)
		v1.GET("/profiles", h.listProfiles)

		// Authenticated endpoints
		authed := v1.Group("")
		authed.Use(auth.Middleware(cfg.Auth, func(c *gin.Context, msg string) {
			writeJSONError(c, http.StatusUnauthorized, "unauthorized", msg)
		}))
		{
			authed.POST("/chat", h.chat)
			authed.POST("/conversations", h.createConversation)
			authed.GET("/conversations", h.listConversations)
			authed.GET("/conversations/:id", h.getConversation)
			authed.PATCH("/conversations/:id", h.updateConversation)
			authed.DELETE("/conversations/:id", h.deleteConversation)
			authed.GET("/conversations/:id/messages", h.listMessages)
			authed.POST("/conversations/:id/stop", h.stopRun)
		}
	}

	return r
}

type handler struct {
	svc *chat.Service
}

func (h *handler) healthz(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":   "ok",
		"profiles": h.svc.ProfileNames(),
		"version":  config.Version,
	})
}

func (h *handler) listProfiles(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"items": h.svc.ListProfiles(),
	})
}

func (h *handler) chat(c *gin.Context) {
	identity, ok := auth.FromGin(c)
	if !ok {
		writeJSONError(c, http.StatusUnauthorized, "unauthorized", "missing caller identity")
		return
	}

	var req chat.ChatRequest
	if err := decodeJSONBody(c.Request.Body, &req, false); err != nil {
		writeJSONError(c, http.StatusBadRequest, "invalid_input", "invalid JSON request body")
		return
	}

	stream, err := h.svc.StartStream(c.Request.Context(), identity, req)
	if err != nil {
		writeServiceError(c, err)
		return
	}

	// Only write SSE headers after all validation, ownership, and lock checks have passed.
	c.Header("Content-Type", "text/event-stream; charset=utf-8")
	c.Header("Cache-Control", "no-cache, no-transform")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)
	c.Writer.Flush()

	stream.WriteTo(c.Request.Context(), newSSEWriter(c.Writer))
}

func (h *handler) stopRun(c *gin.Context) {
	identity, ok := auth.FromGin(c)
	if !ok {
		writeJSONError(c, http.StatusUnauthorized, "unauthorized", "missing caller identity")
		return
	}

	var req chat.StopRequest
	if err := decodeJSONBody(c.Request.Body, &req, true); err != nil {
		writeJSONError(c, http.StatusBadRequest, "invalid_input", "invalid JSON request body")
		return
	}

	res, err := h.svc.StopRun(c.Request.Context(), identity, c.Param("id"), req)
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, res)
}

func (h *handler) createConversation(c *gin.Context) {
	identity, ok := auth.FromGin(c)
	if !ok {
		writeJSONError(c, http.StatusUnauthorized, "unauthorized", "missing caller identity")
		return
	}

	var req chat.CreateConversationRequest
	if err := decodeJSONBody(c.Request.Body, &req, true); err != nil {
		writeJSONError(c, http.StatusBadRequest, "invalid_input", "invalid JSON request body")
		return
	}

	conv, err := h.svc.CreateConversation(c.Request.Context(), identity, req)
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusCreated, conv)
}

func (h *handler) listConversations(c *gin.Context) {
	identity, ok := auth.FromGin(c)
	if !ok {
		writeJSONError(c, http.StatusUnauthorized, "unauthorized", "missing caller identity")
		return
	}

	limit, err := parseOptionalPositiveInt(c.Query("limit"))
	if err != nil {
		writeJSONError(c, http.StatusBadRequest, "invalid_input", "limit must be a positive integer")
		return
	}

	page, err := h.svc.ListConversations(c.Request.Context(), identity, c.Query("cursor"), limit)
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, page)
}

func (h *handler) getConversation(c *gin.Context) {
	identity, ok := auth.FromGin(c)
	if !ok {
		writeJSONError(c, http.StatusUnauthorized, "unauthorized", "missing caller identity")
		return
	}

	conv, err := h.svc.GetConversation(c.Request.Context(), identity, c.Param("id"))
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, conv)
}

func (h *handler) updateConversation(c *gin.Context) {
	identity, ok := auth.FromGin(c)
	if !ok {
		writeJSONError(c, http.StatusUnauthorized, "unauthorized", "missing caller identity")
		return
	}

	var req chat.UpdateConversationRequest
	if err := decodeJSONBody(c.Request.Body, &req, false); err != nil {
		writeJSONError(c, http.StatusBadRequest, "invalid_input", "invalid JSON request body")
		return
	}

	conv, err := h.svc.UpdateConversation(c.Request.Context(), identity, c.Param("id"), req)
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, conv)
}

func (h *handler) deleteConversation(c *gin.Context) {
	identity, ok := auth.FromGin(c)
	if !ok {
		writeJSONError(c, http.StatusUnauthorized, "unauthorized", "missing caller identity")
		return
	}

	if err := h.svc.DeleteConversation(c.Request.Context(), identity, c.Param("id")); err != nil {
		writeServiceError(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (h *handler) listMessages(c *gin.Context) {
	identity, ok := auth.FromGin(c)
	if !ok {
		writeJSONError(c, http.StatusUnauthorized, "unauthorized", "missing caller identity")
		return
	}

	limit, err := parseOptionalPositiveInt(c.Query("limit"))
	if err != nil {
		writeJSONError(c, http.StatusBadRequest, "invalid_input", "limit must be a positive integer")
		return
	}

	page, err := h.svc.ListMessages(c.Request.Context(), identity, c.Param("id"), c.Query("before"), limit)
	if err != nil {
		writeServiceError(c, err)
		return
	}
	c.JSON(http.StatusOK, page)
}

func decodeJSONBody(body io.ReadCloser, dst any, allowEmpty bool) error {
	if body == nil {
		if allowEmpty {
			return nil
		}
		return io.EOF
	}
	dec := json.NewDecoder(body)
	err := dec.Decode(dst)
	if errors.Is(err, io.EOF) && allowEmpty {
		return nil
	}
	return err
}

func parseOptionalPositiveInt(raw string) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return 0, errors.New("must be positive integer")
	}
	return v, nil
}
