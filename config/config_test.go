package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoad_Success(t *testing.T) {
	content := `
[server]
listen = ":9105"

[flame_api]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "test_public_key"
private_key = "test_private_key"
company_id = 123
project_id = "org-test"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu_usage"]
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.Server.Listen != ":9105" {
		t.Errorf("expected listen :9105, got %s", cfg.Server.Listen)
	}
	if cfg.FlameAPI.Endpoint != "https://api.ucloud.cn" {
		t.Errorf("expected endpoint https://api.ucloud.cn, got %s", cfg.FlameAPI.Endpoint)
	}
	if cfg.Credential.CompanyId != 123 {
		t.Errorf("expected company_id 123, got %d", cfg.Credential.CompanyId)
	}
	if len(cfg.Scrape) != 1 {
		t.Fatalf("expected 1 scrape item, got %d", len(cfg.Scrape))
	}
	if cfg.Scrape[0].ProductKey != "cvm" {
		t.Errorf("expected product_key cvm, got %s", cfg.Scrape[0].ProductKey)
	}
}

func TestLoad_ApplyDefaults(t *testing.T) {
	content := `
[flame_api]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"
company_id = 123
project_id = "org-test"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	// 检查默认值
	if cfg.Server.Listen != ":9105" {
		t.Errorf("expected default listen :9105, got %s", cfg.Server.Listen)
	}
	if cfg.Server.MetricsPath != "/metrics" {
		t.Errorf("expected default metrics_path /metrics, got %s", cfg.Server.MetricsPath)
	}
	if cfg.FlameAPI.TimeoutMs != 8000 {
		t.Errorf("expected default timeout_ms 8000, got %d", cfg.FlameAPI.TimeoutMs)
	}
	if cfg.FlameAPI.ReqBatchMax != 50 {
		t.Errorf("expected default req_batch_max 50, got %d", cfg.FlameAPI.ReqBatchMax)
	}
	if cfg.Poller.IntervalSec != 60 {
		t.Errorf("expected default interval_sec 60, got %d", cfg.Poller.IntervalSec)
	}
	if cfg.Poller.StaleMultiplier != 3 {
		t.Errorf("expected default stale_multiplier 3, got %d", cfg.Poller.StaleMultiplier)
	}
	if cfg.Scrape[0].PollIntervalSec != 60 {
		t.Errorf("expected scrape poll_interval_sec inherit default 60, got %d", cfg.Scrape[0].PollIntervalSec)
	}
}

func TestLoad_ValidationErrors(t *testing.T) {
	tests := []struct {
		name    string
		content string
		wantErr string
	}{
		{
			name: "missing endpoint",
			content: `
[flame_api]
[credential]
public_key = "pk"
private_key = "sk"
company_id = 123
project_id = "org-test"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
`,
			wantErr: "flame_api.endpoint is required",
		},
		{
			name: "missing public_key",
			content: `
[flame_api]
endpoint = "https://api.ucloud.cn"
[credential]
private_key = "sk"
company_id = 123
project_id = "org-test"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
`,
			wantErr: "credential.public_key is required",
		},
		{
			name: "missing company_id",
			content: `
[flame_api]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
project_id = "org-test"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
`,
			wantErr: "credential.company_id must be > 0",
		},
		{
			name: "empty scrape",
			content: `
[flame_api]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
company_id = 123
project_id = "org-test"
`,
			wantErr: "at least one [[scrape]] entry is required",
		},
		{
			name: "scrape missing product_key",
			content: `
[flame_api]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
company_id = 123
project_id = "org-test"
[[scrape]]
resource_ids = ["uhost-1"]
metrics = ["cpu"]
`,
			wantErr: "scrape[0].product_key is required",
		},
		{
			name: "scrape missing resource_ids",
			content: `
[flame_api]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
company_id = 123
project_id = "org-test"
[[scrape]]
product_key = "cvm"
metrics = ["cpu"]
`,
			wantErr: "scrape[0].resource_ids is required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmpFile := createTempConfig(t, tt.content)
			defer os.Remove(tmpFile)

			_, err := Load(tmpFile)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if err.Error() != "validate config: "+tt.wantErr {
				t.Errorf("expected error %q, got %q", tt.wantErr, err.Error())
			}
		})
	}
}

func TestLoad_FileNotFound(t *testing.T) {
	_, err := Load("/nonexistent/config.toml")
	if err == nil {
		t.Fatal("expected error for nonexistent file")
	}
}

func TestLoad_InvalidTOML(t *testing.T) {
	content := `invalid toml content [[[`
	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	_, err := Load(tmpFile)
	if err == nil {
		t.Fatal("expected error for invalid TOML")
	}
}

// createTempConfig 创建临时配置文件
func createTempConfig(t *testing.T, content string) string {
	t.Helper()
	tmpDir := t.TempDir()
	tmpFile := filepath.Join(tmpDir, "config.toml")
	if err := os.WriteFile(tmpFile, []byte(content), 0644); err != nil {
		t.Fatalf("create temp config: %v", err)
	}
	return tmpFile
}
