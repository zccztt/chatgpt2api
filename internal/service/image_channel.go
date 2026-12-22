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
	"sort"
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

// tryAcquire returns an immediately available channel without waiting. The
// regular account pool can use the request when every channel is at capacity.
func (d *imageChannelDispatcher) tryAcquire(channels []config.ImageChannel, excluded map[string]bool) (config.ImageChannel, func(), bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	selected, selectedLoad := -1, 2.0
	if len(channels) == 0 {
		return config.ImageChannel{}, nil, false
	}
	start := d.cursor % len(channels)
	for offset := 0; offset < len(channels); offset++ {
		index := (start + offset) % len(channels)
		channel := channels[index]
		if excluded[channel.ID] {
			continue
		}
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
	if selected < 0 {
		return config.ImageChannel{}, nil, false
	}
	channel := channels[selected]
	d.active[channel.ID]++
	d.cursor = (selected + 1) % len(channels)
	return channel, func() { d.release(channel.ID) }, true
}

func (s *AIService) imagesViaChannels(ctx context.Context, request ImageRequest, callLog *CallLog, channels []config.ImageChannel) ([]ImageResult, error) {
	channels = imageChannelsForModel(channels, request.Model)
	if len(channels) == 0 {
		err := newImageError(fmt.Errorf("所选图片模型没有可用的中转渠道：%s", request.Model))
		callLog.Save("调用失败", "failed", map[string]any{"error": err.Error()})
		return nil, err
	}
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

func imageChannelsForModel(channels []config.ImageChannel, model string) []config.ImageChannel {
	result := make([]config.ImageChannel, 0, len(channels))
	for _, channel := range channels {
		models := append(append([]string(nil), channel.Models...), channel.Model)
		for _, item := range models {
			if strings.TrimSpace(item) == model {
				result = append(result, channel)
				break
			}
		}
	}
	return result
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
		result, retryable, err := s.generateImageOnChannel(ctx, request, callLog, index, channel)
		release()
		if err != nil {
			lastErr = err
			if !retryable || ctx.Err() != nil {
				return ImageResult{}, err
			}
			callLog.Add("中转渠道请求失败，切换其他渠道", map[string]any{"position": index, "error": err.Error()})
			continue
		}
		return result, nil
	}
	if lastErr == nil {
		lastErr = errors.New("没有可用的图片中转渠道")
	}
	return ImageResult{}, lastErr
}

func (s *AIService) generateImageViaAvailableChannels(ctx context.Context, request ImageRequest, callLog *CallLog, index int, channels []config.ImageChannel) (ImageResult, bool, error) {
	excluded := make(map[string]bool, len(channels))
	attempted := false
	var lastErr error
	for len(excluded) < len(channels) {
		channel, release, available := s.channels.tryAcquire(channels, excluded)
		if !available {
			return ImageResult{}, attempted, lastErr
		}
		excluded[channel.ID] = true
		attempted = true
		callLog.Add("分配图片中转渠道", map[string]any{"position": index, "channel": channel.Name})
		result, retryable, err := s.generateImageOnChannel(ctx, request, callLog, index, channel)
		release()
		if err == nil {
			return result, true, nil
		}
		lastErr = err
		if !retryable || ctx.Err() != nil {
			return ImageResult{}, true, err
		}
		callLog.Add("中转渠道请求失败，改用其他图片上游", map[string]any{"position": index, "error": err.Error()})
	}
	return ImageResult{}, attempted, lastErr
}

func (s *AIService) generateImageOnChannel(ctx context.Context, request ImageRequest, callLog *CallLog, index int, channel config.ImageChannel) (ImageResult, bool, error) {
	channelRequest := request
	channelRequest.Model = selectedImageChannelModel(channel, request.Model)
	data, revisedPrompt, retryable, err := s.requestImageChannel(ctx, channel, channelRequest)
	if err != nil {
		return ImageResult{}, retryable, err
	}
	if revisedPrompt == "" {
		revisedPrompt = request.Prompt
	}
	stored, err := s.images.Save(ctx, data, request.BaseURL, request.Prompt)
	if err != nil {
		return ImageResult{}, false, err
	}
	callLog.Add("图片已保存", map[string]any{"position": index, "channel": channel.Name, "url": stored.URL})
	return ImageResult{B64: base64.StdEncoding.EncodeToString(data), URL: stored.URL, RevisedPrompt: revisedPrompt}, false, nil
}

func selectedImageChannelModel(channel config.ImageChannel, requested string) string {
	models := append([]string(nil), channel.Models...)
	if len(models) == 0 && channel.Model != "" {
		models = []string{channel.Model}
	}
	for _, model := range models {
		if model == requested {
			return model
		}
	}
	if len(models) > 0 {
		return models[0]
	}
	return requested
}

func (s *AIService) requestImageChannel(ctx context.Context, channel config.ImageChannel, request ImageRequest) ([]byte, string, bool, error) {
	endpoints, err := imageChannelEndpointCandidates(channel.BaseURL, len(request.Images) > 0)
	if err != nil {
		return nil, "", false, errors.New("图片中转渠道地址无效")
	}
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
	var response *http.Response
	var endpointURL string
	var asyncEndpoint bool
	for index, endpoint := range endpoints {
		channelRequest := request
		if endpoint.Async && len(channelRequest.Images) > 0 && len(channelRequest.ImageURLs) == 0 {
			if s.images == nil {
				return nil, "", false, errors.New("图片中转编辑无法保存参考图")
			}
			channelRequest.ImageURLs = make([]string, 0, len(channelRequest.Images))
			for imageIndex, data := range channelRequest.Images {
				stored, saveErr := s.images.Save(ctx, data, channelRequest.BaseURL, imageValue(channelRequest.ImageNames, imageIndex, "reference.png"))
				if saveErr != nil {
					return nil, "", false, saveErr
				}
				channelRequest.ImageURLs = append(channelRequest.ImageURLs, stored.URL)
			}
		}
		_, contentType, body, bodyErr := imageChannelRequestBody(channel, channelRequest, endpoint.Async)
		if bodyErr != nil {
			return nil, "", false, bodyErr
		}
		req, requestErr := http.NewRequestWithContext(requestCtx, http.MethodPost, endpoint.URL, body)
		if requestErr != nil {
			return nil, "", false, errors.New("图片中转请求地址无效")
		}
		req.Header.Set("Authorization", "Bearer "+channel.APIKey)
		req.Header.Set("Content-Type", contentType)
		req.Header.Set("Accept", "application/json")
		response, err = client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, "", false, ctx.Err()
			}
			return nil, "", true, errors.New("图片中转渠道连接失败")
		}
		endpointURL, asyncEndpoint = endpoint.URL, endpoint.Async
		if index+1 < len(endpoints) && imageChannelRouteNotFound(response.StatusCode) {
			_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
			response.Body.Close()
			continue
		}
		break
	}
	if response == nil {
		return nil, "", false, errors.New("图片中转渠道请求失败")
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
		response.Body.Close()
		retryable := response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden || response.StatusCode == http.StatusRequestTimeout || response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= http.StatusInternalServerError
		status := response.StatusCode
		requestPath := ""
		if parsed, parseErr := url.Parse(endpointURL); parseErr == nil && parsed.Path != "" {
			requestPath = parsed.Path
		}
		if requestPath == "" {
			requestPath = "/images/generations"
			if len(request.Images) > 0 {
				requestPath = "/images/edits"
			}
		}
		if imageChannelRouteNotFound(status) {
			operation := "文生图"
			code := "image_channel_generation_unsupported"
			if len(request.Images) > 0 {
				operation = "参考图编辑"
				code = "image_channel_edit_unsupported"
			}
			allow := strings.TrimSpace(response.Header.Get("Allow"))
			message := fmt.Sprintf("图片中转渠道%s接口未接受 POST 请求（POST %s，HTTP %d）", operation, requestPath, status)
			if allow != "" {
				message += fmt.Sprintf("，上游允许的方法：%s", allow)
			}
			return nil, "", true, &ImageError{
				Err:    errors.New(message),
				Status: http.StatusBadGateway,
				Type:   "upstream_error",
				Code:   code,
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
	response.Body.Close()
	if err != nil || len(responseBody) > maxImageChannelResponseBytes {
		return nil, "", true, errors.New("图片中转渠道响应读取失败")
	}
	if asyncEndpoint {
		return s.waitAsyncImageChannel(ctx, client, endpointURL, channel.APIKey, responseBody)
	}
	return decodeImageChannelResponse(ctx, client, responseBody, request.BaseURL)
}

func decodeImageChannelResponse(ctx context.Context, client *http.Client, responseBody []byte, _ string) ([]byte, string, bool, error) {
	var result struct {
		Data []struct {
			URL           string `json:"url"`
			B64JSON       string `json:"b64_json"`
			RevisedPrompt string `json:"revised_prompt"`
		} `json:"data"`
	}
	if err := json.Unmarshal(responseBody, &result); err != nil || len(result.Data) == 0 {
		return nil, "", true, errors.New("图片中转渠道响应中没有可识别的图片结果，需返回 data[0].b64_json 或 data[0].url")
	}
	if result.Data[0].URL != "" {
		return downloadImageChannelURL(ctx, client, result.Data[0].URL, "", result.Data[0].RevisedPrompt)
	}
	if result.Data[0].B64JSON == "" {
		return nil, "", true, errors.New("图片中转渠道响应中没有可识别的图片结果，需返回 data[0].b64_json 或 data[0].url")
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

func downloadImageChannelURL(ctx context.Context, client *http.Client, rawURL, apiKey, revisedPrompt string) ([]byte, string, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, "", true, errors.New("图片中转渠道结果地址无效")
	}
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	response, err := client.Do(req)
	if err != nil {
		return nil, "", true, errors.New("图片中转渠道结果下载失败")
	}
	data, readErr := io.ReadAll(io.LimitReader(response.Body, maxImageChannelResponseBytes+1))
	response.Body.Close()
	if readErr != nil || len(data) > maxImageChannelResponseBytes || response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, "", true, errors.New("图片中转渠道结果下载失败")
	}
	imageData, err := normalizeImageChannelImage(data)
	if err != nil {
		return nil, "", true, err
	}
	return imageData, revisedPrompt, false, nil
}

type asyncImageItem struct {
	ID            string `json:"id"`
	URL           string `json:"url"`
	B64JSON       string `json:"b64_json"`
	RevisedPrompt string `json:"revised_prompt"`
}

type asyncImageTask struct {
	ID            string           `json:"id"`
	TaskID        string           `json:"task_id"`
	Status        string           `json:"status"`
	Error         string           `json:"error"`
	URL           string           `json:"url"`
	B64JSON       string           `json:"b64_json"`
	RevisedPrompt string           `json:"revised_prompt"`
	Data          []asyncImageItem `json:"data"`
}

func (s *AIService) waitAsyncImageChannel(ctx context.Context, client *http.Client, endpointURL, apiKey string, responseBody []byte) ([]byte, string, bool, error) {
	var queued struct {
		ID            string           `json:"id"`
		TaskID        string           `json:"task_id"`
		Status        string           `json:"status"`
		Error         string           `json:"error"`
		URL           string           `json:"url"`
		B64JSON       string           `json:"b64_json"`
		RevisedPrompt string           `json:"revised_prompt"`
		Data          []asyncImageItem `json:"data"`
		Items         []asyncImageTask `json:"items"`
	}
	if err := json.Unmarshal(responseBody, &queued); err != nil {
		return nil, "", true, errors.New("图片中转异步接口未返回任务 ID")
	}
	queuedID := queued.ID
	if queuedID == "" {
		queuedID = queued.TaskID
	}
	if queuedID == "" && len(queued.Items) > 0 {
		queuedID = queued.Items[0].ID
	}
	if queuedID == "" && len(queued.Data) > 0 {
		queuedID = queued.Data[0].ID
	}
	if data, prompt, done, err := decodeAsyncImageData(ctx, client, apiKey, append(queued.Data, asyncImageItem{URL: queued.URL, B64JSON: queued.B64JSON, RevisedPrompt: queued.RevisedPrompt})); done || err != nil {
		return data, prompt, err != nil, err
	}
	if queuedID == "" {
		return nil, "", true, errors.New("图片中转异步接口未返回任务 ID")
	}
	parsed, err := url.Parse(endpointURL)
	if err != nil {
		return nil, "", false, errors.New("图片中转异步查询地址无效")
	}
	pathValue := strings.TrimRight(parsed.Path, "/")
	for _, suffix := range []string{"/generations", "/edits"} {
		if strings.HasSuffix(pathValue, suffix) {
			pathValue = strings.TrimSuffix(pathValue, suffix)
			break
		}
	}
	parsed.Path = pathValue
	parsed.RawQuery = url.Values{"ids": {queuedID}}.Encode()
	pollURL := parsed.String()
	timeoutSeconds := s.config.Image.PollTimeoutSeconds
	if timeoutSeconds <= 0 {
		timeoutSeconds = 300
	}
	pollCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSeconds)*time.Second)
	defer cancel()
	interval := s.config.Image.PollIntervalSeconds
	if interval <= 0 {
		interval = 2
	}
	for {
		select {
		case <-pollCtx.Done():
			if ctx.Err() != nil {
				return nil, "", false, ctx.Err()
			}
			return nil, "", true, errors.New("图片中转异步任务查询超时")
		case <-time.After(time.Duration(interval * float64(time.Second))):
		}
		req, err := http.NewRequestWithContext(pollCtx, http.MethodGet, pollURL, nil)
		if err != nil {
			return nil, "", true, errors.New("图片中转异步查询请求无效")
		}
		req.Header.Set("Authorization", "Bearer "+apiKey)
		req.Header.Set("Accept", "application/json")
		response, err := client.Do(req)
		if err != nil {
			return nil, "", true, errors.New("图片中转异步查询失败")
		}
		body, readErr := io.ReadAll(io.LimitReader(response.Body, maxImageChannelResponseBytes+1))
		response.Body.Close()
		if readErr != nil || len(body) > maxImageChannelResponseBytes {
			return nil, "", true, errors.New("图片中转异步查询响应读取失败")
		}
		if response.StatusCode < 200 || response.StatusCode >= 300 {
			return nil, "", response.StatusCode >= 500 || response.StatusCode == http.StatusTooManyRequests, fmt.Errorf("图片中转异步查询返回 HTTP %d", response.StatusCode)
		}
		var result struct {
			ID      string           `json:"id"`
			Status  string           `json:"status"`
			Error   string           `json:"error"`
			URL     string           `json:"url"`
			B64JSON string           `json:"b64_json"`
			Data    json.RawMessage  `json:"data"`
			Items   []asyncImageTask `json:"items"`
		}
		if err := json.Unmarshal(body, &result); err != nil {
			return nil, "", true, errors.New("图片中转异步查询返回格式无效")
		}
		if len(result.Items) == 0 && len(result.Data) > 0 {
			var tasks []asyncImageTask
			if json.Unmarshal(result.Data, &tasks) == nil && len(tasks) > 0 && (tasks[0].Status != "" || tasks[0].Error != "" || len(tasks[0].Data) > 0) {
				result.Items = tasks
			} else {
				var images []asyncImageItem
				if json.Unmarshal(result.Data, &images) == nil {
					if data, prompt, done, decodeErr := decodeAsyncImageData(ctx, client, apiKey, append(images, asyncImageItem{URL: result.URL, B64JSON: result.B64JSON})); done || decodeErr != nil {
						return data, prompt, decodeErr != nil, decodeErr
					}
				}
			}
		}
		if len(result.Items) == 0 {
			if result.URL != "" || result.B64JSON != "" {
				if data, prompt, done, decodeErr := decodeAsyncImageData(ctx, client, apiKey, []asyncImageItem{{URL: result.URL, B64JSON: result.B64JSON}}); done || decodeErr != nil {
					return data, prompt, decodeErr != nil, decodeErr
				}
			}
			if result.ID == "" {
				return nil, "", true, errors.New("图片中转异步查询返回格式无效")
			}
			result.Items = []asyncImageTask{{ID: result.ID, Status: result.Status, Error: result.Error, URL: result.URL, B64JSON: result.B64JSON}}
		}
		item := result.Items[0]
		if item.Status == "error" {
			message := item.Error
			if message == "" {
				message = "图片中转异步任务失败"
			}
			return nil, "", false, errors.New(message)
		}
		if data, prompt, done, err := decodeAsyncImageData(ctx, client, apiKey, append(item.Data, asyncImageItem{URL: item.URL, B64JSON: item.B64JSON, RevisedPrompt: item.RevisedPrompt})); done || err != nil {
			return data, prompt, err != nil, err
		}
	}
}

func decodeAsyncImageData(ctx context.Context, client *http.Client, apiKey string, items []asyncImageItem) ([]byte, string, bool, error) {
	if len(items) == 0 {
		return nil, "", false, nil
	}
	item := items[0]
	if item.B64JSON != "" {
		encoded, err := base64.StdEncoding.DecodeString(item.B64JSON)
		if err != nil {
			return nil, "", true, errors.New("图片中转渠道返回的图片数据无效")
		}
		imageData, err := normalizeImageChannelImage(encoded)
		if err != nil {
			return nil, "", true, err
		}
		return imageData, item.RevisedPrompt, true, nil
	}
	if item.URL == "" {
		return nil, "", false, nil
	}
	data, prompt, _, err := downloadImageChannelURL(ctx, client, item.URL, apiKey, item.RevisedPrompt)
	return data, prompt, true, err
}

type imageChannelEndpointCandidate struct {
	URL   string
	Async bool
}

// imageChannelEndpointCandidates keeps the OpenAI-compatible route first. If a
// root/base URL does not expose that route, it also tries the known async task
// route used by compatible image-task proxies.
func imageChannelEndpointCandidates(raw string, edit bool) ([]imageChannelEndpointCandidate, error) {
	primary, err := imageChannelEndpoint(raw, edit)
	if err != nil {
		return nil, err
	}
	candidates := []imageChannelEndpointCandidate{{URL: primary, Async: isAsyncImageChannelEndpoint(primary)}}

	value := strings.TrimRight(strings.TrimSpace(raw), "/")
	parsed, err := url.Parse(value)
	if err != nil {
		return candidates, nil
	}
	pathValue := strings.TrimRight(parsed.Path, "/")
	for _, suffix := range []string{"/images/generations", "/images/edits", "/image-tasks/generations", "/image-tasks/edits", "/generations", "/edits"} {
		if strings.HasSuffix(pathValue, suffix) {
			return candidates, nil
		}
	}

	operation := "generations"
	if edit {
		operation = "edits"
	}
	parsed.Path = "/api/image-tasks/" + operation
	parsed.RawPath = ""
	parsed.RawQuery = ""
	parsed.Fragment = ""
	fallback := parsed.String()
	if fallback != primary {
		candidates = append(candidates, imageChannelEndpointCandidate{URL: fallback, Async: true})
	}
	return candidates, nil
}

func imageChannelRouteNotFound(status int) bool {
	return status == http.StatusNotFound || status == http.StatusMethodNotAllowed || status == http.StatusNotImplemented
}

func isAsyncImageChannelEndpoint(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil {
		return false
	}
	pathValue := strings.TrimRight(parsed.Path, "/")
	return strings.HasSuffix(pathValue, "/image-tasks/generations") || strings.HasSuffix(pathValue, "/image-tasks/edits")
}

// FetchImageChannelModels retrieves model IDs without returning the API key to
// the browser. It accepts both a normal /v1 base URL and a complete async image
// endpoint URL.
func FetchImageChannelModels(ctx context.Context, raw, apiKey string) ([]string, error) {
	candidates, err := imageChannelModelEndpoints(raw)
	if err != nil {
		return nil, errors.New("图片中转渠道地址无效")
	}
	for _, endpoint := range candidates {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			continue
		}
		if strings.TrimSpace(apiKey) != "" {
			req.Header.Set("Authorization", "Bearer "+apiKey)
		}
		req.Header.Set("Accept", "application/json")
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			continue
		}
		body, readErr := io.ReadAll(io.LimitReader(response.Body, 4<<20))
		response.Body.Close()
		if readErr != nil || response.StatusCode < 200 || response.StatusCode >= 300 {
			continue
		}
		models := decodeImageChannelModels(body)
		if len(models) > 0 {
			return models, nil
		}
	}
	return nil, errors.New("图片中转渠道未提供可读取的模型列表接口")
}

func imageChannelModelEndpoints(raw string) ([]string, error) {
	value := strings.TrimRight(strings.TrimSpace(raw), "/")
	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("invalid image channel URL")
	}
	pathValue := strings.TrimRight(parsed.Path, "/")
	for _, suffix := range []string{"/images/generations", "/images/edits", "/image-tasks/generations", "/image-tasks/edits", "/generations", "/edits"} {
		if strings.HasSuffix(pathValue, suffix) {
			value = strings.TrimSuffix(value, suffix)
			pathValue = strings.TrimRight(strings.TrimSuffix(pathValue, suffix), "/")
			break
		}
	}
	base := strings.TrimRight(value, "/")
	origin := parsed.Scheme + "://" + parsed.Host
	items := []string{base + "/models"}
	if !strings.HasSuffix(base, "/v1") {
		items = append(items, base+"/v1/models")
	}
	items = append(items, origin+"/v1/models", origin+"/models")
	seen := map[string]bool{}
	result := make([]string, 0, len(items))
	for _, item := range items {
		if !seen[item] {
			seen[item] = true
			result = append(result, item)
		}
	}
	return result, nil
}

func decodeImageChannelModels(body []byte) []string {
	var envelope struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
		Models []struct {
			ID string `json:"id"`
		} `json:"models"`
	}
	if json.Unmarshal(body, &envelope) == nil {
		seen := map[string]bool{}
		items := make([]string, 0, len(envelope.Data)+len(envelope.Models))
		for _, item := range append(envelope.Data, envelope.Models...) {
			id := strings.TrimSpace(item.ID)
			if id != "" && !seen[id] {
				seen[id] = true
				items = append(items, id)
			}
		}
		if len(items) > 0 {
			sort.Strings(items)
			return items
		}
	}
	var values []string
	if json.Unmarshal(body, &values) == nil {
		seen := map[string]bool{}
		items := make([]string, 0, len(values))
		for _, value := range values {
			value = strings.TrimSpace(value)
			if value != "" && !seen[value] {
				seen[value] = true
				items = append(items, value)
			}
		}
		sort.Strings(items)
		return items
	}
	return nil
}

// imageChannelEndpoint accepts an OpenAI-compatible base URL and complete
// generation/edit endpoint URLs. Some proxies expose the same JSON contract
// under a custom route such as /api/image-tasks/generations, so a complete
// endpoint is preserved and its sibling edit route is derived when needed.
func imageChannelEndpoint(raw string, edit bool) (string, error) {
	value := strings.TrimRight(strings.TrimSpace(raw), "/")
	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("invalid image channel URL")
	}
	pathValue := strings.TrimRight(parsed.Path, "/")
	for _, pair := range [][2]string{{"/images/generations", "/images/edits"}, {"/generations", "/edits"}} {
		for _, current := range pair {
			if !strings.HasSuffix(pathValue, current) {
				continue
			}
			target := pair[0]
			if edit {
				target = pair[1]
			}
			return strings.TrimSuffix(value, current) + target, nil
		}
	}
	if strings.HasSuffix(pathValue, "/image-tasks") {
		if edit {
			return value + "/edits", nil
		}
		return value + "/generations", nil
	}
	if edit {
		return value + "/images/edits", nil
	}
	return value + "/images/generations", nil
}

// imageChannelRequestBody keeps each generated or edited output in a separate
// request so both operations share the channel's concurrency limit.
func imageChannelRequestBody(channel config.ImageChannel, request ImageRequest, asyncEndpoint bool) (string, string, *bytes.Buffer, error) {
	if len(request.Images) == 0 {
		payload := map[string]any{"model": selectedImageChannelModel(channel, request.Model), "prompt": request.Prompt}
		if !asyncEndpoint {
			payload["n"] = 1
		}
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
	if asyncEndpoint {
		if len(request.Masks) > 0 {
			return "", "", nil, &ImageError{Err: errors.New("图片中转异步编辑接口暂不支持 mask"), Status: http.StatusBadRequest, Type: "invalid_request_error", Code: "invalid_image_mask"}
		}
		images := make([]string, 0, len(request.Images))
		for index, data := range request.Images {
			if len(data) == 0 {
				return "", "", nil, &ImageError{Err: errors.New("参考图内容为空"), Status: http.StatusBadRequest, Type: "invalid_request_error", Code: "invalid_image"}
			}
			if len(request.ImageURLs) > index && request.ImageURLs[index] != "" {
				images = append(images, request.ImageURLs[index])
			} else {
				images = append(images, "data:"+imageMIME(request.ImageMIMEs, index, data)+";base64,"+base64.StdEncoding.EncodeToString(data))
			}
		}
		payload := map[string]any{"model": selectedImageChannelModel(channel, request.Model), "prompt": request.Prompt, "images": images}
		if request.Size != "" {
			payload["size"] = request.Size
		}
		if request.Quality != "" {
			payload["quality"] = request.Quality
		}
		encoded, err := json.Marshal(payload)
		if err != nil {
			return "", "", nil, errors.New("图片中转编辑请求无法编码")
		}
		return "/images/edits", "application/json", bytes.NewBuffer(encoded), nil
	}
	if len(request.Masks) > 1 {
		return "", "", nil, &ImageError{Err: errors.New("图片中转编辑仅支持一张蒙版，应用于第一张参考图"), Status: http.StatusBadRequest, Type: "invalid_request_error", Code: "invalid_image_mask"}
	}
	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)
	fields := [][2]string{{"model", selectedImageChannelModel(channel, request.Model)}, {"prompt", request.Prompt}, {"n", "1"}}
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

func imageMIME(mimes []string, index int, data []byte) string {
	if index >= 0 && index < len(mimes) && strings.TrimSpace(mimes[index]) != "" {
		return strings.TrimSpace(mimes[index])
	}
	return http.DetectContentType(data)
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
