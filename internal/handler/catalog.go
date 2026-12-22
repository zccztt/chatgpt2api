package handler

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/zccztt/chatgpt2api/internal/config"
	"github.com/zccztt/chatgpt2api/internal/service"
)

type CatalogHandler struct {
	service *service.CatalogService
	config  *config.Config
}

func NewCatalogHandler(service *service.CatalogService, config *config.Config) *CatalogHandler {
	return &CatalogHandler{service: service, config: config}
}

func (h *CatalogHandler) RegisterRoutes(router *gin.RouterGroup) { router.GET("/models", h.list) }

func (h *CatalogHandler) list(c *gin.Context) {
	refresh, _ := strconv.ParseBool(c.Query("refresh"))
	ids, err := h.service.List(c.Request.Context(), refresh)
	if err != nil {
		writeError(c, http.StatusBadGateway, err)
		return
	}
	channelModels := map[string]bool{}
	if h.config.UseImageChannelMode() {
		for _, channel := range h.config.ActiveImageChannels() {
			for _, model := range append(append([]string(nil), channel.Models...), channel.Model) {
				if model = strings.TrimSpace(model); model != "" {
					channelModels[model] = true
				}
			}
		}
	}
	admin := identity(c).Role == "admin"
	data := make([]gin.H, 0, len(ids))
	for _, id := range ids {
		isChannelModel := channelModels[id]
		if isChannelModel && !admin {
			continue
		}
		item := gin.H{"id": id, "object": "model", "created": 0, "owned_by": "chatgpt2api", "permission": []any{}, "root": id, "parent": nil}
		if id == h.config.ImageModelName || isChannelModel {
			item["type"] = "image"
		}
		data = append(data, item)
	}
	c.JSON(http.StatusOK, gin.H{"object": "list", "data": data})
}
