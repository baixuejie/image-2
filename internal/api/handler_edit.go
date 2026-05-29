package api

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strconv"

	"github.com/baixuejie/image-2/internal/apperr"
	"github.com/baixuejie/image-2/internal/task"
	"github.com/gin-gonic/gin"
)

const (
	editMaxImages       = 10
	editMaxBytesPerFile = 10 << 20 // 10 MiB
	editMaxMemory       = 64 << 20 // 64 MiB
)

var allowedEditMIMEs = map[string]struct{}{
	"image/png":  {},
	"image/jpeg": {},
	"image/webp": {},
}

func EditHandler(svc TaskService, guard CallbackGuard) gin.HandlerFunc {
	return func(c *gin.Context) {
		if err := c.Request.ParseMultipartForm(editMaxMemory); err != nil {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_request", "Malformed multipart body.", ""))
			return
		}
		form := c.Request.MultipartForm
		if form == nil {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_request", "Malformed multipart body.", ""))
			return
		}

		prompt := c.PostForm("prompt")
		if prompt == "" {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_prompt", "prompt is required.", "prompt"))
			return
		}
		if len(prompt) > 4000 {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_prompt", "prompt is too long.", "prompt"))
			return
		}

		n := 1
		if v := c.PostForm("n"); v != "" {
			parsed, err := strconv.Atoi(v)
			if err != nil || parsed < 1 || parsed > 10 {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_n", "n must be in [1,10].", "n"))
				return
			}
			n = parsed
		}

		size := c.PostForm("size")
		if size == "" {
			size = "1024x1024"
		}
		if _, ok := allowedSizes[size]; !ok {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_size", "size not supported.", "size"))
			return
		}

		files := form.File["image"]
		if len(files) == 0 || len(files) > editMaxImages {
			renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "image must contain 1-10 files.", "image"))
			return
		}

		imageBytes := make([][]byte, 0, len(files))
		imageMIMEs := make([]string, 0, len(files))
		for _, fh := range files {
			if fh.Size > editMaxBytesPerFile {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "image exceeds 10MB.", "image"))
				return
			}
			f, err := fh.Open()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "failed to open image.", "image"))
				return
			}
			data, err := io.ReadAll(f)
			f.Close()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image", "failed to read image.", "image"))
				return
			}
			head := data
			if len(head) > 512 {
				head = head[:512]
			}
			sniffed := http.DetectContentType(head)
			if _, ok := allowedEditMIMEs[sniffed]; !ok {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image_type", "image content-type not supported.", "image"))
				return
			}
			declared := fh.Header.Get("Content-Type")
			if declared != "" && declared != sniffed {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_image_type", "image content-type mismatches actual bytes.", "image"))
				return
			}
			imageBytes = append(imageBytes, data)
			imageMIMEs = append(imageMIMEs, sniffed)
		}

		var maskB64 string
		var maskMIME string
		if maskFiles := form.File["mask"]; len(maskFiles) > 0 {
			mh := maskFiles[0]
			if mh.Size > editMaxBytesPerFile {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask", "mask exceeds 10MB.", "mask"))
				return
			}
			f, err := mh.Open()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask", "failed to open mask.", "mask"))
				return
			}
			data, err := io.ReadAll(f)
			f.Close()
			if err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask", "failed to read mask.", "mask"))
				return
			}
			head := data
			if len(head) > 512 {
				head = head[:512]
			}
			sniffed := http.DetectContentType(head)
			if _, ok := allowedEditMIMEs[sniffed]; !ok {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask_type", "mask content-type not supported.", "mask"))
				return
			}
			declared := mh.Header.Get("Content-Type")
			if declared != "" && declared != sniffed {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_mask_type", "mask content-type mismatches actual bytes.", "mask"))
				return
			}
			maskB64 = base64.StdEncoding.EncodeToString(data)
			maskMIME = sniffed
		}

		callbackURL := c.GetHeader("X-Callback-Url")
		if callbackURL != "" && guard != nil {
			if err := guard.Validate(callbackURL); err != nil {
				renderErr(c, apperr.New(400, "invalid_request_error", "invalid_callback_url", "callback url is not allowed: "+err.Error(), "X-Callback-Url"))
				return
			}
		}

		b64Images := make([]string, 0, len(imageBytes))
		for _, b := range imageBytes {
			b64Images = append(b64Images, base64.StdEncoding.EncodeToString(b))
		}

		payload := map[string]any{
			"model":           c.PostForm("model"),
			"prompt":          prompt,
			"n":               n,
			"size":            size,
			"quality":         c.PostForm("quality"),
			"background":      c.PostForm("background"),
			"output_format":   c.PostForm("output_format"),
			"response_format": c.PostForm("response_format"),
			"images":          b64Images,
			"image_mimes":     imageMIMEs,
			"mask":            maskB64,
			"mask_mime":       maskMIME,
		}
		raw, _ := json.Marshal(payload)

		k, _ := APIKeyFromContext(c)
		t, err := svc.CreateTask(c.Request.Context(), task.CreateRequest{
			APIKeyID:       k.ID,
			Type:           task.TypeEdit,
			RequestPayload: raw,
			CallbackURL:    callbackURL,
			CallbackSecret: c.GetHeader("X-Callback-Secret"),
		})
		if err != nil {
			renderErr(c, apperr.New(500, "server_error", "internal_error", "failed to create task.", ""))
			return
		}
		c.JSON(http.StatusAccepted, gin.H{
			"task_id": t.ID,
			"status":  t.Status,
			"created": t.CreatedAt.Unix(),
			"data":    []any{},
		})
	}
}
