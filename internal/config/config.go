package config

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

type Config struct {
	APIKey         string          `yaml:"api-key" json:"-"`
	DatabaseURL    string          `yaml:"-" json:"-"`
	BaseURL        string          `yaml:"base_url" json:"base_url"`
	Proxy          string          `yaml:"proxy" json:"proxy"`
	SystemPrompt   string          `yaml:"global_system_prompt" json:"global_system_prompt"`
	DefaultModel   string          `yaml:"default_upstream_model_name" json:"default_upstream_model_name"`
	ThinkingEffort string          `yaml:"default_thinking_effort" json:"default_thinking_effort"`
	ImageModelName string          `yaml:"image_model_name" json:"image_model_name"`
	Account        AccountSettings `yaml:"account" json:"account"`
	Image          ImageSettings   `yaml:"image" json:"image"`
	ProxyRuntime   ProxyRuntime    `yaml:"proxy_runtime" json:"proxy_runtime"`
	Cache          CacheSettings   `yaml:"chat_completion_cache" json:"chat_completion_cache"`
	MaxUploadMB    int64           `yaml:"max_upload_mb" json:"max_upload_mb"`
	Port           string          `yaml:"-" json:"-"`
	Bind           string          `yaml:"-" json:"-"`
	Version        string          `yaml:"-" json:"-"`
	path           string
	raw            map[string]any
	mu             sync.RWMutex
}

// 未配置对外生图模型名称时使用的名称
const defaultImageModelName = "gpt-image-2.6"

type AccountSettings struct {
	RefreshIntervalMinute int  `yaml:"refresh_interval_minute" json:"refresh_interval_minute"`
	AutoRemoveInvalid     bool `yaml:"auto_remove_invalid" json:"auto_remove_invalid"`
	RemoveConversation    bool `yaml:"remove_conversation_after_result" json:"remove_conversation_after_result"`
}

type ImageSettings struct {
	RetentionDays          int            `yaml:"retention_days" json:"retention_days"`
	PollTimeoutSeconds     int            `yaml:"poll_timeout_secs" json:"poll_timeout_secs"`
	PollIntervalSeconds    float64        `yaml:"poll_interval_secs" json:"poll_interval_secs"`
	PollInitialWaitSeconds float64        `yaml:"poll_initial_wait_secs" json:"poll_initial_wait_secs"`
	AccountConcurrency     int            `yaml:"account_concurrency" json:"account_concurrency"`
	AccountRetries         int            `yaml:"account_retries" json:"account_retries"`
	AccountDailyLimit      int            `yaml:"account_daily_limit" json:"account_daily_limit"`
	ChannelMode            bool           `yaml:"channel_mode" json:"channel_mode"`
	Channels               []ImageChannel `yaml:"channels" json:"channels"`
	CodexModel             string         `yaml:"codex_model" json:"codex_model"`
	CodexImageModel        string         `yaml:"codex_image_model" json:"codex_image_model"`
	MinFreeMB              int            `yaml:"min_free_mb" json:"min_free_mb"`
	Storage                ImageStorage   `yaml:"storage" json:"storage"`
}

type ImageChannel struct {
	ID          string   `yaml:"id" json:"id"`
	Name        string   `yaml:"name" json:"name"`
	BaseURL     string   `yaml:"base_url" json:"base_url"`
	Model       string   `yaml:"model,omitempty" json:"model,omitempty"` // legacy single-model configuration
	Models      []string `yaml:"models,omitempty" json:"models,omitempty"`
	APIKey      string   `yaml:"api_key" json:"-"`
	Enabled     bool     `yaml:"enabled" json:"enabled"`
	Concurrency int      `yaml:"concurrency" json:"concurrency"`
}

type PublicImageChannel struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	BaseURL     string   `json:"base_url"`
	Model       string   `json:"model,omitempty"`
	Models      []string `json:"models"`
	Enabled     bool     `json:"enabled"`
	Concurrency int      `json:"concurrency"`
	HasAPIKey   bool     `json:"has_api_key"`
}

type ImageStorage struct {
	Enabled        bool   `yaml:"enabled" json:"enabled"`
	Mode           string `yaml:"mode" json:"mode"`
	WebDAVURL      string `yaml:"webdav_url" json:"webdav_url"`
	WebDAVUsername string `yaml:"webdav_username" json:"webdav_username"`
	WebDAVPassword string `yaml:"webdav_password" json:"-"`
	WebDAVRootPath string `yaml:"webdav_root_path" json:"webdav_root_path"`
	PublicBaseURL  string `yaml:"public_base_url" json:"public_base_url"`
}

type ProxyRuntime struct {
	Enabled          bool              `yaml:"enabled" json:"enabled"`
	EgressMode       string            `yaml:"egress_mode" json:"egress_mode"`
	ProxyURL         string            `yaml:"proxy_url" json:"proxy_url"`
	ResourceProxyURL string            `yaml:"resource_proxy_url" json:"resource_proxy_url"`
	Clearance        ClearanceSettings `yaml:"clearance" json:"clearance"`
}

type ClearanceSettings struct {
	Mode            string `yaml:"mode" json:"mode"`
	CFCookies       string `yaml:"cf_cookies" json:"-"`
	CFClearance     string `yaml:"cf_clearance" json:"-"`
	UserAgent       string `yaml:"user_agent" json:"user_agent"`
	FlareSolverrURL string `yaml:"flaresolverr_url" json:"flaresolverr_url"`
	TimeoutSeconds  int    `yaml:"timeout_sec" json:"timeout_sec"`
	RefreshInterval int    `yaml:"refresh_interval" json:"refresh_interval"`
}

type CacheSettings struct {
	Enabled                bool `yaml:"enabled" json:"enabled"`
	TTLSeconds             int  `yaml:"ttl_seconds" json:"ttl_seconds"`
	MaxEntries             int  `yaml:"max_entries" json:"max_entries"`
	StreamCache            bool `yaml:"stream_cache" json:"stream_cache"`
	NormalizeMessages      bool `yaml:"normalize_messages" json:"normalize_messages"`
	DropAdjacentDuplicates bool `yaml:"drop_adjacent_duplicates" json:"drop_adjacent_duplicates"`
	DropAssistantHistory   bool `yaml:"drop_assistant_history" json:"drop_assistant_history"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	cfg := &Config{DefaultModel: "auto", ThinkingEffort: "auto", MaxUploadMB: 50, Port: "3000", Version: "0.0.0", path: path, raw: map[string]any{}, Account: AccountSettings{RefreshIntervalMinute: 5, AutoRemoveInvalid: true}, Image: ImageSettings{RetentionDays: 30, PollTimeoutSeconds: 300, PollIntervalSeconds: 5, PollInitialWaitSeconds: 10, AccountConcurrency: 3, AccountRetries: 2, CodexModel: "gpt-6-luna", CodexImageModel: "gpt-image-2.6", MinFreeMB: 500, Storage: ImageStorage{Mode: "local", WebDAVRootPath: "chatgpt2api/images"}}, Cache: CacheSettings{Enabled: true, TTLSeconds: 60, MaxEntries: 256, StreamCache: true, NormalizeMessages: true, DropAdjacentDuplicates: true}}
	if len(data) > 0 {
		if err := yaml.Unmarshal(data, cfg); err != nil {
			return nil, err
		}
		if err := yaml.Unmarshal(data, &cfg.raw); err != nil {
			return nil, err
		}
	}
	if cfg.ImageModelName == "" {
		cfg.ImageModelName = defaultImageModelName
	}
	cfg.DatabaseURL = os.Getenv("DATABASE_URL")
	if cfg.DatabaseURL == "" {
		cfg.DatabaseURL = "sqlite:///" + filepath.Join("data", "chatgpt2api.db")
	}
	if value := os.Getenv("CHATGPT2API_AUTH_KEY"); value != "" {
		cfg.APIKey = value
	}
	if value := os.Getenv("PORT"); value != "" {
		cfg.Port = value
	}
	// 监听地址。默认空 = 监听全部网卡(0.0.0.0)，与历史行为一致。
	// 需要收紧到回环时设 BIND_ADDR=127.0.0.1；端口仍由 PORT 决定，不要写进 BIND_ADDR。
	if value := strings.TrimSpace(os.Getenv("BIND_ADDR")); value != "" {
		if err := validateBind(value); err != nil {
			return nil, err
		}
		cfg.Bind = value
	}
	if data, err := os.ReadFile("VERSION"); err == nil && strings.TrimSpace(string(data)) != "" {
		cfg.Version = strings.TrimSpace(string(data))
	}
	if cfg.APIKey == "" {
		return nil, errors.New("请先在 config.yaml 或 CHATGPT2API_AUTH_KEY 中设置管理员密钥")
	}
	return cfg, nil
}

// validateBind 只接受裸的监听地址（IP 或主机名），端口必须通过 PORT 配置。
// 否则 net.JoinHostPort 会把 "127.0.0.1:8080" 当成主机名，启动时只报难以理解的解析错误。
func validateBind(value string) error {
	if _, err := netip.ParseAddr(value); err == nil {
		return nil
	}
	if strings.ContainsAny(value, ":/[]") {
		return fmt.Errorf("BIND_ADDR 只填写监听地址（IP 或主机名），不要包含端口或方括号；端口请用 PORT 配置：%q", value)
	}
	if strings.ContainsAny(value, " \t\r\n%") {
		return fmt.Errorf("BIND_ADDR 不是合法的监听地址：%q", value)
	}
	return nil
}

func (c *Config) Public() map[string]any {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.publicLocked()
}

func (c *Config) Update(values map[string]any) (map[string]any, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if enablingImageChannels, ok := values["image_channel_mode"].(bool); ok && enablingImageChannels && !hasActiveImageChannel(c.Image.Channels) {
		return nil, errors.New("请先添加至少一个已启用且配置了 API Key 的图片渠道")
	}
	image, _ := c.raw["image"].(map[string]any)
	if image == nil {
		image = map[string]any{}
	}
	account, _ := c.raw["account"].(map[string]any)
	if account == nil {
		account = map[string]any{}
	}
	imageFields := map[string]string{"image_retention_days": "retention_days", "image_poll_timeout_secs": "poll_timeout_secs", "image_poll_interval_secs": "poll_interval_secs", "image_poll_initial_wait_secs": "poll_initial_wait_secs", "image_account_concurrency": "account_concurrency", "image_account_retries": "account_retries", "image_account_daily_limit": "account_daily_limit", "image_channel_mode": "channel_mode", "image_codex_model": "codex_model", "image_codex_image_model": "codex_image_model", "image_min_free_mb": "min_free_mb"}
	accountFields := map[string]string{"refresh_account_interval_minute": "refresh_interval_minute", "auto_remove_invalid_accounts": "auto_remove_invalid", "remove_conversation_after_result": "remove_conversation_after_result"}
	for field, key := range imageFields {
		if value, ok := values[field]; ok {
			image[key] = value
			delete(values, field)
		}
	}
	for field, key := range accountFields {
		if value, ok := values[field]; ok {
			account[key] = value
			delete(values, field)
		}
	}
	if value, ok := values["image_storage"]; ok {
		if storage, ok := value.(map[string]any); ok {
			previous, _ := image["storage"].(map[string]any)
			if storage["webdav_password"] == nil || storage["webdav_password"] == "" {
				storage["webdav_password"] = previous["webdav_password"]
			}
			delete(storage, "has_webdav_password")
		}
		image["storage"] = value
		delete(values, "image_storage")
	}
	c.raw["image"], c.raw["account"] = image, account
	for key, value := range values {
		if key != "api-key" {
			if key == "proxy_runtime" {
				value = preserveClearance(c.raw[key], value)
			}
			c.raw[key] = value
		}
	}
	data, err := yaml.Marshal(c.raw)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(c.path, data, 0600); err != nil {
		return nil, err
	}
	var current Config
	if err := yaml.Unmarshal(data, &current); err != nil {
		return nil, err
	}
	c.Proxy, c.BaseURL, c.SystemPrompt, c.DefaultModel, c.ThinkingEffort, c.Account, c.Image, c.ProxyRuntime, c.Cache = current.Proxy, current.BaseURL, current.SystemPrompt, current.DefaultModel, current.ThinkingEffort, current.Account, current.Image, current.ProxyRuntime, current.Cache
	c.ImageModelName = current.ImageModelName
	if current.MaxUploadMB > 0 {
		c.MaxUploadMB = current.MaxUploadMB
	}
	if c.ImageModelName == "" {
		c.ImageModelName = defaultImageModelName
	}
	return c.publicLocked(), nil
}

func (c *Config) publicLocked() map[string]any {
	result := publicCopy(c.raw)
	delete(result, "image")
	delete(result, "account")
	result["image_model_name"] = c.ImageModelName
	result["image_retention_days"] = c.Image.RetentionDays
	result["image_poll_timeout_secs"] = c.Image.PollTimeoutSeconds
	result["image_poll_interval_secs"] = c.Image.PollIntervalSeconds
	result["image_poll_initial_wait_secs"] = c.Image.PollInitialWaitSeconds
	result["image_account_concurrency"] = c.Image.AccountConcurrency
	result["image_account_retries"] = c.Image.AccountRetries
	result["image_account_daily_limit"] = c.Image.AccountDailyLimit
	result["image_channel_mode"] = c.Image.ChannelMode
	result["image_channels"] = c.publicImageChannelsLocked()
	result["image_codex_model"] = c.Image.CodexModel
	result["image_codex_image_model"] = c.Image.CodexImageModel
	result["image_min_free_mb"] = c.Image.MinFreeMB
	result["refresh_account_interval_minute"] = c.Account.RefreshIntervalMinute
	result["auto_remove_invalid_accounts"] = c.Account.AutoRemoveInvalid
	result["remove_conversation_after_result"] = c.Account.RemoveConversation
	storage := map[string]any{}
	data, _ := yaml.Marshal(c.Image.Storage)
	yaml.Unmarshal(data, &storage)
	storage["has_webdav_password"] = c.Image.Storage.WebDAVPassword != ""
	delete(storage, "webdav_password")
	result["image_storage"] = storage
	maskSecrets(result)
	return result
}

func (c *Config) publicImageChannelsLocked() []PublicImageChannel {
	items := make([]PublicImageChannel, 0, len(c.Image.Channels))
	for _, channel := range c.Image.Channels {
		models := imageChannelModels(channel)
		legacyModel := ""
		if len(models) > 0 {
			legacyModel = models[0]
		}
		items = append(items, PublicImageChannel{
			ID:          channel.ID,
			Name:        channel.Name,
			BaseURL:     channel.BaseURL,
			Model:       legacyModel,
			Models:      models,
			Enabled:     channel.Enabled,
			Concurrency: channel.Concurrency,
			HasAPIKey:   channel.APIKey != "",
		})
	}
	return items
}

func (c *Config) ImageChannels() []PublicImageChannel {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.publicImageChannelsLocked()
}

func (c *Config) ActiveImageChannels() []ImageChannel {
	c.mu.RLock()
	defer c.mu.RUnlock()
	items := make([]ImageChannel, 0, len(c.Image.Channels))
	for _, channel := range c.Image.Channels {
		if channel.Enabled && channel.APIKey != "" && channel.ID != "" {
			items = append(items, channel)
		}
	}
	return items
}

// ImageChannelAPIKey is used only by the server-side model discovery endpoint.
// It never appears in public configuration responses.
func (c *Config) ImageChannelAPIKey(id string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, channel := range c.Image.Channels {
		if channel.ID == id && channel.APIKey != "" {
			return channel.APIKey, true
		}
	}
	return "", false
}

func hasActiveImageChannel(channels []ImageChannel) bool {
	for _, channel := range channels {
		if channel.Enabled && channel.APIKey != "" && channel.ID != "" {
			return true
		}
	}
	return false
}

func (c *Config) UseImageChannelMode() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Image.ChannelMode
}

func (c *Config) SaveImageChannel(channel ImageChannel) (PublicImageChannel, error) {
	channel.ID = strings.TrimSpace(channel.ID)
	channel.Name = strings.TrimSpace(channel.Name)
	channel.BaseURL = strings.TrimRight(strings.TrimSpace(channel.BaseURL), "/")
	channel.Model = strings.TrimSpace(channel.Model)
	channel.Models = normalizeImageChannelModels(channel.Models, channel.Model)
	channel.APIKey = strings.TrimSpace(channel.APIKey)
	if channel.ID == "" || channel.Name == "" || channel.BaseURL == "" || len(channel.Models) == 0 {
		return PublicImageChannel{}, errors.New("渠道编号、名称、地址和至少一个模型均为必填项")
	}
	channel.Model = channel.Models[0]
	if len(channel.Name) > 64 || len(channel.APIKey) > 4096 || strings.ContainsAny(channel.APIKey, "\r\n") {
		return PublicImageChannel{}, errors.New("渠道字段长度或格式不正确")
	}
	for _, model := range channel.Models {
		if len(model) > 128 {
			return PublicImageChannel{}, errors.New("渠道模型名称长度不正确")
		}
	}
	endpoint, err := url.Parse(channel.BaseURL)
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return PublicImageChannel{}, errors.New("渠道地址须为不含账号、密码和查询参数的 HTTP 或 HTTPS 地址")
	}
	if channel.Concurrency == 0 {
		channel.Concurrency = 1
	}
	if channel.Concurrency < 1 || channel.Concurrency > 64 {
		return PublicImageChannel{}, errors.New("单渠道并发上限须在 1 到 64 之间")
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	channels := append([]ImageChannel(nil), c.Image.Channels...)
	index := -1
	for i := range channels {
		if channels[i].ID == channel.ID {
			index = i
			break
		}
	}
	if index >= 0 && channel.APIKey == "" {
		channel.APIKey = channels[index].APIKey
	}
	if channel.APIKey == "" {
		return PublicImageChannel{}, errors.New("请填写渠道 API Key")
	}
	if index >= 0 {
		channels[index] = channel
	} else {
		channels = append(channels, channel)
	}
	if c.Image.ChannelMode && !hasActiveImageChannel(channels) {
		return PublicImageChannel{}, errors.New("启用中转模式时至少保留一个已启用且配置了 API Key 的图片渠道")
	}
	if err := c.persistImageChannelsLocked(channels); err != nil {
		return PublicImageChannel{}, err
	}
	models := imageChannelModels(channel)
	return PublicImageChannel{ID: channel.ID, Name: channel.Name, BaseURL: channel.BaseURL, Model: models[0], Models: models, Enabled: channel.Enabled, Concurrency: channel.Concurrency, HasAPIKey: true}, nil
}

func normalizeImageChannelModels(models []string, legacy string) []string {
	seen := map[string]bool{}
	result := make([]string, 0, len(models)+1)
	for _, raw := range append(append([]string(nil), models...), legacy) {
		model := strings.TrimSpace(raw)
		if model != "" && !seen[model] {
			seen[model] = true
			result = append(result, model)
		}
	}
	return result
}

func imageChannelModels(channel ImageChannel) []string {
	return normalizeImageChannelModels(channel.Models, channel.Model)
}

func (c *Config) DeleteImageChannel(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	index := -1
	for i := range c.Image.Channels {
		if c.Image.Channels[i].ID == id {
			index = i
			break
		}
	}
	if index < 0 {
		return errors.New("图片渠道不存在")
	}
	channels := make([]ImageChannel, 0, len(c.Image.Channels)-1)
	channels = append(channels, c.Image.Channels[:index]...)
	channels = append(channels, c.Image.Channels[index+1:]...)
	if c.Image.ChannelMode && !hasActiveImageChannel(channels) {
		return errors.New("请先关闭图片中转模式，再删除最后一个已启用渠道")
	}
	return c.persistImageChannelsLocked(channels)
}

func (c *Config) persistImageChannelsLocked(channels []ImageChannel) error {
	imageSettings := map[string]any{}
	if current, ok := c.raw["image"].(map[string]any); ok {
		for key, value := range current {
			imageSettings[key] = value
		}
	}
	imageSettings["channels"] = channels
	nextRaw := make(map[string]any, len(c.raw)+1)
	for key, value := range c.raw {
		nextRaw[key] = value
	}
	nextRaw["image"] = imageSettings
	data, err := yaml.Marshal(nextRaw)
	if err != nil {
		return err
	}
	if err := os.WriteFile(c.path, data, 0600); err != nil {
		return err
	}
	if err := os.Chmod(c.path, 0600); err != nil {
		return err
	}
	var current Config
	if err := yaml.Unmarshal(data, &current); err != nil {
		return err
	}
	c.raw = nextRaw
	c.Image = current.Image
	return nil
}
func publicCopy(values map[string]any) map[string]any {
	data, _ := yaml.Marshal(values)
	result := map[string]any{}
	yaml.Unmarshal(data, &result)
	delete(result, "api-key")
	return result
}
func maskSecrets(values map[string]any) {
	if runtime, ok := values["proxy_runtime"].(map[string]any); ok {
		if clearance, ok := runtime["clearance"].(map[string]any); ok {
			cookies, _ := clearance["cf_cookies"].(string)
			token, _ := clearance["cf_clearance"].(string)
			clearance["has_cf_cookies"] = cookies != ""
			clearance["has_cf_clearance"] = token != ""
			delete(clearance, "cf_cookies")
			delete(clearance, "cf_clearance")
		}
	}
}
func preserveClearance(current any, incoming any) any {
	next, ok := incoming.(map[string]any)
	if !ok {
		return incoming
	}
	previous, _ := current.(map[string]any)
	previousClearance, _ := previous["clearance"].(map[string]any)
	clearance, _ := next["clearance"].(map[string]any)
	if clearance == nil {
		return incoming
	}
	if clearance["has_cf_cookies"] == true && clearance["cf_cookies"] == nil {
		clearance["cf_cookies"] = previousClearance["cf_cookies"]
	}
	if clearance["has_cf_clearance"] == true && clearance["cf_clearance"] == nil {
		clearance["cf_clearance"] = previousClearance["cf_clearance"]
	}
	delete(clearance, "has_cf_cookies")
	delete(clearance, "has_cf_clearance")
	return next
}
