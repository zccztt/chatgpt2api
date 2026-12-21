package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zccztt/chatgpt2api/internal/config"
	"github.com/zccztt/chatgpt2api/internal/repository"
)

func TestImageChannelsDistributeConcurrentImagesWithinChannelLimits(t *testing.T) {
	var pngBuffer bytes.Buffer
	if err := png.Encode(&pngBuffer, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal("PNG fixture encoding failed")
	}
	imageValue := base64.StdEncoding.EncodeToString(pngBuffer.Bytes())
	keys := []string{"fixture-one", "fixture-two"}
	var active [2]int32
	var maximum [2]int32
	var requests [2]int32
	servers := make([]*httptest.Server, 2)
	channels := make([]config.ImageChannel, 2)
	for index := range servers {
		index := index
		servers[index] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/v1/images/generations" {
				http.Error(w, "unexpected request", http.StatusNotFound)
				return
			}
			if r.Header.Get("Authorization") != "Bearer "+keys[index] {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			var body struct {
				Model  string `json:"model"`
				Prompt string `json:"prompt"`
				N      int    `json:"n"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "provider-image" || body.N != 1 || body.Prompt == "" {
				http.Error(w, "invalid request", http.StatusBadRequest)
				return
			}
			current := atomic.AddInt32(&active[index], 1)
			for previous := atomic.LoadInt32(&maximum[index]); current > previous; previous = atomic.LoadInt32(&maximum[index]) {
				if atomic.CompareAndSwapInt32(&maximum[index], previous, current) {
					break
				}
			}
			atomic.AddInt32(&requests[index], 1)
			time.Sleep(35 * time.Millisecond)
			atomic.AddInt32(&active[index], -1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"b64_json": imageValue, "revised_prompt": body.Prompt}}})
		}))
		defer servers[index].Close()
		channels[index] = config.ImageChannel{
			ID:          []string{"channel-1", "channel-2"}[index],
			Name:        "Channel",
			BaseURL:     servers[index].URL + "/v1",
			Model:       "provider-image",
			APIKey:      keys[index],
			Enabled:     true,
			Concurrency: 1,
		}
	}

	repo, err := repository.Open("sqlite:///" + filepath.Join(t.TempDir(), "image-channel.db"))
	if err != nil {
		t.Fatal("test repository setup failed")
	}
	defer repo.Close()
	cfg := &config.Config{ImageModelName: "gpt-image-2.6", Image: config.ImageSettings{ChannelMode: true, Channels: channels, Storage: config.ImageStorage{Mode: "local"}}}
	proxy := NewProxyService(cfg)
	images := &ImageService{repo: repo, config: cfg, root: t.TempDir()}
	logs := NewLogService(repo)
	ai := NewAIService(nil, nil, images, logs, proxy, cfg)

	identity := Identity{ID: "admin", Role: "admin", Routes: []string{"web"}}
	results := make(chan error, 2)
	for range 2 {
		go func() {
			callLog := logs.NewCallLog(identity, "/v1/images/generations", "gpt-image-2.6", "test", "draw", time.Now())
			generated, err := ai.Images(context.Background(), ImageRequest{Prompt: "draw", Model: "gpt-image-2.6", Count: 2, BaseURL: "http://service.example.test"}, callLog)
			if err == nil && len(generated) != 2 {
				err = errors.New("unexpected number of image results")
			}
			results <- err
		}()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal("channel image generation failed")
		}
	}
	for index := range servers {
		if got := atomic.LoadInt32(&maximum[index]); got > 1 {
			t.Fatal("channel concurrency limit was exceeded")
		}
		if got := atomic.LoadInt32(&requests[index]); got == 0 {
			t.Fatal("image batches were not distributed across all channels")
		}
	}
}

func TestImageChannelEditForwardsMultipleReferencesAndMask(t *testing.T) {
	var source bytes.Buffer
	if err := png.Encode(&source, image.NewRGBA(image.Rect(0, 0, 3, 2))); err != nil {
		t.Fatal("PNG fixture encoding failed")
	}
	var observed atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/images/edits" || !strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data;") {
			http.Error(w, "unexpected edit request", http.StatusBadRequest)
			return
		}
		if r.Header.Get("Authorization") != "Bearer synthetic-edit-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			http.Error(w, "invalid multipart request", http.StatusBadRequest)
			return
		}
		if r.FormValue("model") != "provider-edit-image" || r.FormValue("prompt") != "update the reference" || r.FormValue("n") != "1" || r.FormValue("size") != "1024x1024" || r.FormValue("quality") != "high" {
			http.Error(w, "invalid edit parameters", http.StatusBadRequest)
			return
		}
		form := r.MultipartForm
		if len(form.File["image[]"]) != 2 || len(form.File["mask"]) != 1 || len(form.File["image"]) != 0 {
			http.Error(w, "invalid image fields", http.StatusBadRequest)
			return
		}
		for index, expectedName := range []string{"first.png", "second.png"} {
			file, err := form.File["image[]"][index].Open()
			if err != nil {
				http.Error(w, "image could not open", http.StatusBadRequest)
				return
			}
			actual, readErr := io.ReadAll(file)
			file.Close()
			if readErr != nil || form.File["image[]"][index].Filename != expectedName || !bytes.Equal(actual, source.Bytes()) {
				http.Error(w, "image did not match the fixture", http.StatusBadRequest)
				return
			}
		}
		maskFile, err := form.File["mask"][0].Open()
		if err != nil {
			http.Error(w, "mask could not open", http.StatusBadRequest)
			return
		}
		mask, readErr := io.ReadAll(maskFile)
		maskFile.Close()
		if readErr != nil || !bytes.Equal(mask, source.Bytes()) || form.File["mask"][0].Filename != "edit-mask.png" {
			http.Error(w, "mask did not match the fixture", http.StatusBadRequest)
			return
		}
		observed.Store(true)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"b64_json": base64.StdEncoding.EncodeToString(source.Bytes())}}})
	}))
	defer server.Close()

	channel := config.ImageChannel{BaseURL: server.URL + "/v1", Model: "provider-edit-image", APIKey: "synthetic-edit-key"}
	request := ImageRequest{
		Prompt: "update the reference", Size: "1024x1024", Quality: "high",
		Images: [][]byte{source.Bytes(), source.Bytes()}, ImageNames: []string{"first.png", "second.png"},
		Masks: [][]byte{source.Bytes()}, MaskNames: []string{"edit-mask.png"},
	}
	result, revised, retryable, err := (&AIService{config: &config.Config{Image: config.ImageSettings{PollTimeoutSeconds: 5}}}).requestImageChannel(context.Background(), channel, request)
	if err != nil || retryable || revised != "" || !bytes.Equal(result, source.Bytes()) || !observed.Load() {
		t.Fatal("image edit did not preserve its synthetic references and mask")
	}
}

func TestImageChannelMixedGenerationAndEditsShareConcurrencyLimits(t *testing.T) {
	var fixture bytes.Buffer
	if err := png.Encode(&fixture, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal("PNG fixture encoding failed")
	}
	imageValue := base64.StdEncoding.EncodeToString(fixture.Bytes())
	var active [2]int32
	var maximum [2]int32
	var generations [2]int32
	var edits [2]int32
	servers := make([]*httptest.Server, 2)
	channels := make([]config.ImageChannel, 2)
	for index := range servers {
		index := index
		servers[index] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			multipartRequest := strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data;")
			if r.Method != http.MethodPost || (!multipartRequest && r.URL.Path != "/v1/images/generations") || (multipartRequest && r.URL.Path != "/v1/images/edits") {
				http.Error(w, "unexpected request", http.StatusNotFound)
				return
			}
			if r.Header.Get("Authorization") != "Bearer synthetic-parallel-key" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			if multipartRequest {
				if err := r.ParseMultipartForm(1 << 20); err != nil || r.FormValue("prompt") != "same batch prompt" || r.FormValue("model") != "provider-image" || len(r.MultipartForm.File["image"]) != 1 {
					http.Error(w, "invalid edit request", http.StatusBadRequest)
					return
				}
				atomic.AddInt32(&edits[index], 1)
			} else {
				var body struct {
					Model  string `json:"model"`
					Prompt string `json:"prompt"`
					N      int    `json:"n"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != "provider-image" || body.N != 1 || body.Prompt != "same batch prompt" {
					http.Error(w, "invalid generation request", http.StatusBadRequest)
					return
				}
				atomic.AddInt32(&generations[index], 1)
			}
			current := atomic.AddInt32(&active[index], 1)
			for previous := atomic.LoadInt32(&maximum[index]); current > previous; previous = atomic.LoadInt32(&maximum[index]) {
				if atomic.CompareAndSwapInt32(&maximum[index], previous, current) {
					break
				}
			}
			time.Sleep(35 * time.Millisecond)
			atomic.AddInt32(&active[index], -1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"b64_json": imageValue}}})
		}))
		defer servers[index].Close()
		channels[index] = config.ImageChannel{ID: []string{"mixed-1", "mixed-2"}[index], Name: "Synthetic channel", BaseURL: servers[index].URL + "/v1", Model: "provider-image", APIKey: "synthetic-parallel-key", Enabled: true, Concurrency: 1}
	}

	repo, err := repository.Open("sqlite:///" + filepath.Join(t.TempDir(), "image-channel-mixed.db"))
	if err != nil {
		t.Fatal("test repository setup failed")
	}
	defer repo.Close()
	cfg := &config.Config{ImageModelName: "gpt-image-2.6", Image: config.ImageSettings{ChannelMode: true, Channels: channels, Storage: config.ImageStorage{Mode: "local"}}}
	proxy := NewProxyService(cfg)
	images := &ImageService{repo: repo, config: cfg, root: t.TempDir()}
	logs := NewLogService(repo)
	ai := NewAIService(nil, nil, images, logs, proxy, cfg)
	identity := Identity{ID: "admin", Role: "admin", Routes: []string{"web"}}
	const batchSize = 6
	results := make(chan error, 2)
	for _, edit := range []bool{false, true} {
		edit := edit
		go func() {
			request := ImageRequest{Prompt: "same batch prompt", Model: cfg.ImageModelName, Count: batchSize, BaseURL: "http://service.example.test"}
			if edit {
				request.Images, request.ImageNames = [][]byte{fixture.Bytes()}, []string{"edit.png"}
			}
			callLog := logs.NewCallLog(identity, "/v1/images/generations", cfg.ImageModelName, "test", request.Prompt, time.Now())
			generated, err := ai.Images(context.Background(), request, callLog)
			if err == nil && len(generated) != batchSize {
				err = errors.New("unexpected number of image results")
			}
			results <- err
		}()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal("mixed channel image generation failed")
		}
	}
	for index := range servers {
		if got := atomic.LoadInt32(&maximum[index]); got > 1 || atomic.LoadInt32(&generations[index]) == 0 || atomic.LoadInt32(&edits[index]) == 0 {
			t.Fatal("generation and edits did not share each channel's concurrency limit and distribution")
		}
	}
}

func TestNormalizeImageChannelImageRejectsInvalidImage(t *testing.T) {
	if _, err := normalizeImageChannelImage([]byte("not-image-data")); err == nil {
		t.Fatal("invalid image data was accepted")
	}
}

func TestNonAdminImageRequestsKeepAccountPoolAuthorization(t *testing.T) {
	repo, err := repository.Open("sqlite:///" + filepath.Join(t.TempDir(), "image-channel-auth.db"))
	if err != nil {
		t.Fatal("test repository setup failed")
	}
	defer repo.Close()
	cfg := &config.Config{
		ImageModelName: "gpt-image-2.6",
		Image: config.ImageSettings{
			ChannelMode: true,
			Channels:    []config.ImageChannel{{ID: "channel-1", Name: "Channel", BaseURL: "https://images.example.test/v1", Model: "provider-image", APIKey: "fixture-value", Enabled: true, Concurrency: 1}},
		},
	}
	proxy := NewProxyService(cfg)
	images := &ImageService{repo: repo, config: cfg, root: t.TempDir()}
	logs := NewLogService(repo)
	ai := NewAIService(NewAccountService(repo, proxy), nil, images, logs, proxy, cfg)
	callLog := logs.NewCallLog(Identity{ID: "user", Role: "user", Plans: []string{"plus"}, Routes: []string{"web"}}, "/v1/images/generations", "gpt-image-2.6", "test", "draw", time.Now())
	_, err = ai.Images(context.Background(), ImageRequest{Prompt: "draw", Model: "gpt-image-2.6", Count: 1, Images: [][]byte{[]byte("synthetic-reference-image")}, ImageNames: []string{"reference.png"}}, callLog)
	var imageErr *ImageError
	if !errors.As(err, &imageErr) || imageErr.Status != http.StatusForbidden {
		t.Fatal("non-admin request did not retain its account-pool authorization check")
	}
}

func TestImageChannelRetriesAnotherChannelAfterRateLimit(t *testing.T) {
	var pngBuffer bytes.Buffer
	if err := png.Encode(&pngBuffer, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal("PNG fixture encoding failed")
	}
	var nextChannelRequests int32
	limited := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "rate limited", http.StatusTooManyRequests)
	}))
	defer limited.Close()
	available := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-two" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		atomic.AddInt32(&nextChannelRequests, 1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"b64_json": base64.StdEncoding.EncodeToString(pngBuffer.Bytes())}}})
	}))
	defer available.Close()

	repo, err := repository.Open("sqlite:///" + filepath.Join(t.TempDir(), "image-channel-retry.db"))
	if err != nil {
		t.Fatal("test repository setup failed")
	}
	defer repo.Close()
	cfg := &config.Config{
		ImageModelName: "gpt-image-2.6",
		Image: config.ImageSettings{
			ChannelMode: true,
			Channels: []config.ImageChannel{
				{ID: "channel-limited", Name: "Limited", BaseURL: limited.URL + "/v1", Model: "provider-image", APIKey: "fixture-one", Enabled: true, Concurrency: 1},
				{ID: "channel-available", Name: "Available", BaseURL: available.URL + "/v1", Model: "provider-image", APIKey: "fixture-two", Enabled: true, Concurrency: 1},
			},
			Storage: config.ImageStorage{Mode: "local"},
		},
	}
	proxy := NewProxyService(cfg)
	images := &ImageService{repo: repo, config: cfg, root: t.TempDir()}
	logs := NewLogService(repo)
	ai := NewAIService(nil, nil, images, logs, proxy, cfg)
	callLog := logs.NewCallLog(Identity{ID: "admin", Role: "admin", Routes: []string{"web"}}, "/v1/images/generations", "gpt-image-2.6", "test", "draw", time.Now())
	results, err := ai.Images(context.Background(), ImageRequest{Prompt: "draw", Model: "gpt-image-2.6", Count: 1, BaseURL: "http://service.example.test"}, callLog)
	if err != nil || len(results) != 1 || results[0].URL == "" {
		t.Fatal("image generation did not recover through another channel")
	}
	if got := atomic.LoadInt32(&nextChannelRequests); got != 1 {
		t.Fatal("the alternate image channel was not used exactly once")
	}
}

func TestNormalizeImageChannelImageConvertsToPNG(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 2, 2))
	img.Set(0, 0, color.RGBA{R: 255, A: 255})
	var source bytes.Buffer
	if err := jpeg.Encode(&source, img, nil); err != nil {
		t.Fatal("JPEG fixture encoding failed")
	}
	converted, err := normalizeImageChannelImage(source.Bytes())
	if err != nil {
		t.Fatal("valid JPEG normalization failed")
	}
	if _, format, err := image.Decode(bytes.NewReader(converted)); err != nil || format != "png" {
		t.Fatal("normalized image was not PNG")
	}
}
