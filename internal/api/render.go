package api

import (
	"github.com/baixuejie/image-2/internal/apperr"
	"github.com/gin-gonic/gin"
)

func renderErr(c *gin.Context, e *apperr.Error) {
	c.AbortWithStatusJSON(e.HTTPStatus(), e)
}
