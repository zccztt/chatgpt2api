package config

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidateBind(t *testing.T) {
	for _, value := range []string{"127.0.0.1", "0.0.0.0", "::1", "::", "fe80::1%eth0", "localhost"} {
		if err := validateBind(value); err != nil {
			t.Errorf("validateBind(%q) = %v", value, err)
		}
	}
	for _, value := range []string{"127.0.0.1:8080", "localhost:3000", "[::1]", "1.2.3.4/24", "127.0.0.1 192.168.1.1"} {
		if err := validateBind(value); err == nil {
			t.Errorf("validateBind(%q) = nil, want error", value)
		}
	}
}

func TestImageChannelSecretsStayMaskedAndArePreservedOnEdit(t *testing.T) {
	cfg := &Config{path: filepath.Join(t.TempDir(), "settings.yaml"), raw: map[string]any{}}
	channel := ImageChannel{
		ID:          "image-channel-1",
		Name:        "Primary",
		BaseURL:     "https://images.example.test/v1/",
		Model:       "image-model",
		APIKey:      "fixture-value",
		Enabled:     true,
		Concurrency: 2,
	}
	if _, err := cfg.SaveImageChannel(channel); err != nil {
		t.Fatal("SaveImageChannel failed")
	}

	public, err := json.Marshal(cfg.Public())
	if err != nil {
		t.Fatal("Public config marshal failed")
	}
	if strings.Contains(string(public), channel.APIKey) {
		t.Fatal("public config exposed the channel key")
	}
	if len(cfg.ImageChannels()) != 1 || !cfg.ImageChannels()[0].HasAPIKey {
		t.Fatal("public channel summary is incomplete")
	}

	channel.Name = "Primary edited"
	channel.APIKey = ""
	if _, err := cfg.SaveImageChannel(channel); err != nil {
		t.Fatal("editing a channel without replacing its key failed")
	}
	active := cfg.ActiveImageChannels()
	if len(active) != 1 || active[0].APIKey != "fixture-value" {
		t.Fatal("existing channel key was not preserved")
	}
	if _, err := cfg.Update(map[string]any{"image_channel_mode": true}); err != nil {
		t.Fatal("updating image settings failed")
	}
	if !cfg.UseImageChannelMode() || len(cfg.ActiveImageChannels()) != 1 {
		t.Fatal("generic image settings update did not preserve channels")
	}
	if err := cfg.DeleteImageChannel(channel.ID); err != nil {
		t.Fatal("DeleteImageChannel failed")
	}
	if len(cfg.ImageChannels()) != 0 {
		t.Fatal("deleted channel remained in public settings")
	}
}

func TestSaveImageChannelRejectsInvalidEndpoint(t *testing.T) {
	cfg := &Config{path: filepath.Join(t.TempDir(), "settings.yaml"), raw: map[string]any{}}
	_, err := cfg.SaveImageChannel(ImageChannel{
		ID: "image-channel-1", Name: "Invalid", BaseURL: "ftp://images.example.test/v1", Model: "image-model", APIKey: "fixture-value", Enabled: true,
	})
	if err == nil {
		t.Fatal("invalid channel endpoint was accepted")
	}
}

func TestImageChannelModeRequiresAnEnabledChannel(t *testing.T) {
	cfg := &Config{path: filepath.Join(t.TempDir(), "settings.yaml"), raw: map[string]any{}}
	if _, err := cfg.Update(map[string]any{"image_channel_mode": true}); err == nil {
		t.Fatal("image channel mode was enabled without a configured channel")
	}
	if cfg.UseImageChannelMode() {
		t.Fatal("failed image channel mode update changed in-memory settings")
	}
}

func TestLoadBind(t *testing.T) {
	t.Setenv("CHATGPT2API_AUTH_KEY", "test-key")
	t.Setenv("PORT", "3999")
	path := filepath.Join(t.TempDir(), "config.yaml")

	t.Setenv("BIND_ADDR", " 127.0.0.1 ")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Bind != "127.0.0.1" || cfg.Port != "3999" {
		t.Fatalf("Bind = %q, Port = %q", cfg.Bind, cfg.Port)
	}

	t.Setenv("BIND_ADDR", "127.0.0.1:8080")
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "PORT") {
		t.Fatalf("Load error = %v, want hint about PORT", err)
	}
}
