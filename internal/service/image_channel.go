package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	"image/png"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/zccztt/chatgpt2api/internal/config"
)

const maxImageChannelResponseBytes = 64 << 20
const maxImageChannelPixels = 100_000_000

type imageChannelDispatcher struct {
	mu      sync.Mutex
	active  map[string]int
	cursor  int
	changed chan struct{}
}

func newImageChannelDispatcher() *imageChannelDispatcher {
	return &imageChannelDispatcher{active: map[string]int{}, changed: make(chan struct{})}
}

func (d *imageChannelDispatcher) acquire(ctx context.Context, channels []config.ImageChannel, excluded map[string]bool) (config.ImageChannel, func(), error) {
	for {
		if err := ctx.Err(); err != nil {
			return config.ImageChannel{}, nil, err
		}
		d.mu.Lock()
		remaining := 0
		selected, selectedLoad := -1, 2.0
		if len(channels) > 0 {
			start := d.cursor % len(channels)
			for offset := 0; offset < len(channels); offset++ {
				index := (start + offset) % len(channels)
				channel := channels[index]
				if excluded[channel.ID] {
					continue
				}
				remaining++
				limit := max(1, min(64, channel.Concurrency))
				active := d.active[channel.ID]
				if active >= limit {
					continue
				}
				load := float64(active) / float64(limit)
				if selected < 0 || load < selectedLoad {
					selected, selectedLoad = index, load
				}
			}
		}
		if remaining == 0 {
			d.mu.Unlock()
			return config.ImageChannel{}, nil, errors.New("所有可用的图片中转渠道均已尝试")
		}
		if selected >= 0 {
			channel := channels[selected]
			d.active[channel.ID]++
			d.cursor = (selected + 1) % len(channels)
			d.mu.Unlock()
			return channel, func() { d.release(channel.ID) }, nil
		}
		changed := d.changed
		d.mu.Unlock()
		select {
		case <-ctx.Done():
			return config.ImageChannel{}, nil, ctx.Err()
		case <-changed:
		}
	}
}

func (d *imageChannelDispatcher) release(id string) {
	d.mu.Lock()
	if d.active[id] <= 1 {
		delete(d.active, id)
	} else {
		d.active[id]--
	}
	close(d.changed)
	d.changed = make(chan struct{})
	d.mu.Unlock()
}

func (s *AIService) imagesViaChannels(ctx context.Context, request ImageRequest, callLog *CallLog, channels []config.ImageChannel) ([]ImageResult, error) {
	results := make([]ImageResult, request.Count)
	errs := make(chan error, request.Count)
	var wait sync.WaitGroup
	for index := range request.Count {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			result, err := s.generateImageViaChannels(ctx, request, callLog, index, channels)
			if err != nil {
				errs <- err
				return
			}
			results[index] = result
		}(index)
	}
	wait.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			imageErr := newImageError(err)
			callLog.Save("调用失败", "failed", map[string]any{"error": imageErr.Error()})
			return nil, imageErr
		}
	}
	urls := make([]string, 0, len(results))
	for _, result := range results {
		urls = append(urls, result.URL)
	}
	callLog.Save("调用完成", "success", map[string]any{"urls": urls})
	return results, nil
}

func (s *AIService) generateImageViaChannels(ctx context.Context, request ImageRequest, callLog *CallLog, index int, channels []config.ImageChannel) (ImageResult, error) {
	excluded := make(map[string]bool, len(channels))
	var lastErr error
	for len(excluded) < len(channels) {
		channel, release, err := s.channels.acquire(ctx, channels, excluded)
		if err != nil {
			if lastErr != nil {
				return ImageResult{}, lastErr
			}
			return ImageResult{}, err
		}
		excluded[channel.ID] = true
		callLog.Add("分配图片中转渠道", map[string]any{"position": index, "channel": channel.Name})
		data, revisedPrompt, retryable, err := s.requestImageChannel(ctx, channel, request)
		release()
		if err != nil {
			lastErr = err
			if !retryable || ctx.Err() != nil {
				return ImageResult{}, err
			}
			callLog.Add("中转渠道请求失败，切换其他渠道", map[string]any{"position": index, "error": err.Error()})
			continue
		}
		if revisedPrompt == "" {
			revisedPrompt = request.Prompt
		}
		stored, err := s.images.Save(ctx, data, request.BaseURL, request.Prompt)
		if err != nil {
			return ImageResult{}, err
		}
		return ImageResult{B64: base64.StdEncoding.EncodeToString(data), URL: stored.URL, RevisedPrompt: revisedPrompt}, nil
	}
	if lastErr == nil {
		lastErr = errors.New("没有可用的图片中转渠道")
	}
	return ImageResult{}, lastErr
}

func (s *AIService) requestImageChannel(ctx context.Context, channel config.ImageChannel, request ImageRequest) ([]byte, string, bool, error) {
	base, err := url.Parse(channel.BaseURL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return nil, "", false, errors.New("图片中转渠道地址无效")
	}
	endpoint, contentType, body, err := imageChannelRequestBody(channel, request)
	if err != nil {
		return nil, "", false, err
	}
	endpoint = strings.TrimRight(channel.BaseURL, "/") + endpoint
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		return nil, "", false, errors.New("图片中转请求地址无效")
	}
	req.Header.Set("Authorization", "Bearer "+channel.APIKey)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "application/json")
	client := http.DefaultClient
	if s.proxy != nil {
		client = s.proxy.Client("", false, true)
	}
	timeoutSeconds := s.config.Image.PollTimeoutSeconds
	if timeoutSeconds <= 0 {
		timeoutSeconds = 300
	}
	requestCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSeconds)*time.Second)
	defer cancel()
	response, err := client.Do(req.WithContext(requestCtx))
	if err != nil {
		if ctx.Err() != nil {
			return nil, "", false, ctx.Err()
		}
		return nil, "", true, errors.New("图片中转渠道连接失败")
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
		retryable := response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden || response.StatusCode == http.StatusRequestTimeout || response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= http.StatusInternalServerError
		status := response.StatusCode
		if len(request.Images) > 0 && (status == http.StatusNotFound || status == http.StatusMethodNotAllowed || status == http.StatusNotImplemented) {
			return nil, "", true, &ImageError{
				Err:    fmt.Errorf("图片中转渠道未提供 /images/edits 编辑接口（HTTP %d）", status),
				Status: http.StatusBadGateway,
				Type:   "upstream_error",
				Code:   "image_channel_edit_unsupported",
			}
		}
		errorType, code := "upstream_error", "image_channel_upstream_error"
		if status == http.StatusTooManyRequests {
			errorType, code = "rate_limit_error", "rate_limit_exceeded"
		}
		return nil, "", retryable, &ImageError{
			Err:    fmt.Errorf("图片中转渠道返回 HTTP %d", status),
			Status: status,
			Type:   errorType,
			Code:   code,
		}
	}
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, maxImageChannelResponseBytes+1))
	if err != nil || len(responseBody) > maxImageChannelResponseBytes {
		return nil, "", true, errors.New("图片中转渠道响应读取失败")
	}
	var result struct {
		Data []struct {
			B64JSON       string `json:"b64_json"`
			RevisedPrompt string `json:"revised_prompt"`
		} `json:"data"`
	}
	if err := json.Unmarshal(responseBody, &result); err != nil || len(result.Data) == 0 || result.Data[0].B64JSON == "" {
		return nil, "", true, errors.New("图片中转渠道未返回 b64_json 图片数据")
	}
	encoded, err := base64.StdEncoding.DecodeString(result.Data[0].B64JSON)
	if err != nil {
		return nil, "", true, errors.New("图片中转渠道返回的图片数据无效")
	}
	imageData, err := normalizeImageChannelImage(encoded)
	if err != nil {
		return nil, "", true, err
	}
	return imageData, result.Data[0].RevisedPrompt, false, nil
}

// imageChannelRequestBody keeps each generated or edited output in a separate
// request so both operations share the channel's concurrency limit.
func imageChannelRequestBody(channel config.ImageChannel, request ImageRequest) (string, string, *bytes.Buffer, error) {
	if len(request.Images) == 0 {
		payload := map[string]any{"model": channel.Model, "prompt": request.Prompt, "n": 1}
		if request.Size != "" {
			payload["size"] = request.Size
		}
		if request.Quality != "" {
			payload["quality"] = request.Quality
		}
		data, err := json.Marshal(payload)
		if err != nil {
			return "", "", nil, errors.New("图片中转请求无法编码")
		}
		return "/images/generations", "application/json", bytes.NewBuffer(data), nil
	}
	if len(request.Masks) > 1 {
		return "", "", nil, &ImageError{Err: errors.New("图片中转编辑仅支持一张蒙版，应用于第一张参考图"), Status: http.StatusBadRequest, Type: "invalid_request_error", Code: "invalid_image_mask"}
	}
	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)
	fields := [][2]string{{"model", channel.Model}, {"prompt", request.Prompt}, {"n", "1"}}
	if request.Size != "" {
		fields = append(fields, [2]string{"size", request.Size})
	}
	if request.Quality != "" {
		fields = append(fields, [2]string{"quality", request.Quality})
	}
	for _, field := range fields {
		if err := writer.WriteField(field[0], field[1]); err != nil {
			return "", "", nil, errors.New("图片中转编辑参数无法编码")
		}
	}
	imageField := "image"
	if len(request.Images) > 1 {
		imageField = "image[]"
	}
	for index, data := range request.Images {
		if err := writeImageChannelFile(writer, imageField, imageValue(request.ImageNames, index, fmt.Sprintf("image-%d.png", index+1)), data); err != nil {
			return "", "", nil, err
		}
	}
	// Forward the original image and mask independently. The edit API uses the
	// mask's alpha channel, while account-pool requests keep their existing handling.
	if len(request.Masks) == 1 {
		if err := writeImageChannelFile(writer, "mask", imageValue(request.MaskNames, 0, "mask.png"), request.Masks[0]); err != nil {
			return "", "", nil, err
		}
	}
	if err := writer.Close(); err != nil {
		return "", "", nil, errors.New("图片中转编辑请求无法编码")
	}
	return "/images/edits", writer.FormDataContentType(), body, nil
}

func writeImageChannelFile(writer *multipart.Writer, field, filename string, data []byte) error {
	if len(data) == 0 {
		return &ImageError{Err: errors.New("参考图或蒙版内容为空"), Status: http.StatusBadRequest, Type: "invalid_request_error", Code: "invalid_image"}
	}
	filename = path.Base(strings.ReplaceAll(filename, "\\", "/"))
	filename = strings.NewReplacer("\r", "", "\n", "", "\x00", "").Replace(filename)
	if filename == "" || filename == "." || filename == "/" {
		filename = field + ".png"
	}
	header := make(textproto.MIMEHeader)
	header.Set("Content-Disposition", mime.FormatMediaType("form-data", map[string]string{"name": field, "filename": filename}))
	header.Set("Content-Type", http.DetectContentType(data))
	part, err := writer.CreatePart(header)
	if err != nil {
		return errors.New("参考图或蒙版无法上传")
	}
	if _, err := part.Write(data); err != nil {
		return errors.New("参考图或蒙版无法上传")
	}
	return nil
}

func normalizeImageChannelImage(data []byte) ([]byte, error) {
	config, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || config.Width <= 0 || config.Height <= 0 || int64(config.Width)*int64(config.Height) > maxImageChannelPixels {
		return nil, errors.New("图片中转渠道返回的图片无法解码")
	}
	decoded, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, errors.New("图片中转渠道返回的图片无法解码")
	}
	var output bytes.Buffer
	if err := png.Encode(&output, decoded); err != nil {
		return nil, errors.New("图片中转渠道返回的图片无法保存")
	}
	return output.Bytes(), nil
}
