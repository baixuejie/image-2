package api

import (
	"github.com/baixuejie/image-2/internal/apperr"
	"github.com/gin-gonic/gin"
)

func renderErr(c *gin.Context, e *apperr.Error) {
	c.Header("Content-Type", "application/json; charset=utf-8")
	c.AbortWithStatusJSON(e.HTTPStatus(), e)
}
