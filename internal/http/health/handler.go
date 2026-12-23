package health

import (
	"net/http"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/generated"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http/response"
)

type Handler struct {
	response *response.Writer
}

func New(response *response.Writer) *Handler {
	return &Handler{response: response}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.response.JSON(w, r, http.StatusOK, api.HealthResponse{Status: api.Ok})
}
