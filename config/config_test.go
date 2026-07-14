package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestLoad_Success(t *testing.T) {
	content := `
[server]
listen = ":9105"

[cloudwatch]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "test_public_key"
private_key = "test_private_key"
project_id = "org-test"
region = "cn-bj2"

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
	if cfg.CloudWatch.Endpoint != "https://api.ucloud.cn" {
		t.Errorf("expected endpoint https://api.ucloud.cn, got %s", cfg.CloudWatch.Endpoint)
	}
	if cfg.Credential.ProjectId != "org-test" {
		t.Errorf("expected project_id org-test, got %s", cfg.Credential.ProjectId)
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
[cloudwatch]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"
project_id = "org-test"
region = "cn-bj2"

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
	if cfg.CloudWatch.TimeoutMs != 8000 {
		t.Errorf("expected default timeout_ms 8000, got %d", cfg.CloudWatch.TimeoutMs)
	}
	if cfg.CloudWatch.Concurrency != 20 {
		t.Errorf("expected default concurrency 20, got %d", cfg.CloudWatch.Concurrency)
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

func TestLoad_ConcurrencyLimit(t *testing.T) {
	content := `
[cloudwatch]
endpoint = "https://api.ucloud.cn"
concurrency = 50  # 超过最大值 20

[credential]
public_key = "pk"
private_key = "sk"
project_id = "org-test"
region = "cn-bj2"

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

	// 验证 concurrency 被限制为最大值 20
	if cfg.CloudWatch.Concurrency != 20 {
		t.Errorf("expected concurrency capped at 20, got %d", cfg.CloudWatch.Concurrency)
	}
}

func TestLoad_EnvOverride(t *testing.T) {
	content := `
[cloudwatch]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "toml_public"
private_key = "toml_private"
project_id = "org-test"
region = "cn-bj2"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	// 设置环境变量
	os.Setenv("UCLOUD_PUBLIC_KEY", "env_public")
	os.Setenv("UCLOUD_PRIVATE_KEY", "env_private")
	defer func() {
		os.Unsetenv("UCLOUD_PUBLIC_KEY")
		os.Unsetenv("UCLOUD_PRIVATE_KEY")
	}()

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	// 验证环境变量覆盖了配置文件
	if cfg.Credential.PublicKey != "env_public" {
		t.Errorf("expected public_key env_public, got %s", cfg.Credential.PublicKey)
	}
	if cfg.Credential.PrivateKey != "env_private" {
		t.Errorf("expected private_key env_private, got %s", cfg.Credential.PrivateKey)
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
[cloudwatch]
[credential]
public_key = "pk"
private_key = "sk"
company_id = 123
project_id = "org-test"
region = "cn-bj2"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
`,
			wantErr: "cloudwatch.endpoint is required",
		},
		{
			name: "missing public_key",
			content: `
[cloudwatch]
endpoint = "https://api.ucloud.cn"
[credential]
private_key = "sk"
project_id = "org-test"
region = "cn-bj2"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
`,
			wantErr: "credential.public_key is required",
		},
		{
			name: "missing project_id",
			content: `
[cloudwatch]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
region = "cn-bj2"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
`,
			wantErr: "credential.project_id is required",
		},
		{
			name: "missing region",
			content: `
[cloudwatch]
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
			wantErr: "credential.region is required",
		},
		{
			name: "empty scrape",
			content: `
[cloudwatch]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
project_id = "org-test"
region = "cn-bj2"
`,
			wantErr: "at least one [[scrape]] entry is required",
		},
		{
			name: "scrape missing product_key",
			content: `
[cloudwatch]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
project_id = "org-test"
region = "cn-bj2"
[[scrape]]
resource_ids = ["uhost-1"]
metrics = ["cpu"]
`,
			wantErr: "scrape[0].product_key is required",
		},
		{
			name: "scrape missing resource_ids",
			content: `
[cloudwatch]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
project_id = "org-test"
region = "cn-bj2"
[[scrape]]
product_key = "cvm"
metrics = ["cpu"]
`,
			wantErr: "scrape[0].resource_ids is required when all_metrics=false",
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

func TestLoad_Tags(t *testing.T) {
	content := `
[cloudwatch]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"
project_id = "org-test"
region = "cn-bj2"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu_usage"]
tags = { status = ["Running", "Stopped"], env = ["prod"] }
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if len(cfg.Scrape) != 1 {
		t.Fatalf("expected 1 scrape item, got %d", len(cfg.Scrape))
	}

	tags := cfg.Scrape[0].Tags
	if len(tags) != 2 {
		t.Fatalf("expected 2 tag keys, got %d", len(tags))
	}

	if values, ok := tags["status"]; !ok {
		t.Error("expected 'status' tag key")
	} else {
		if len(values) != 2 || values[0] != "Running" || values[1] != "Stopped" {
			t.Errorf("expected status values [Running Stopped], got %v", values)
		}
	}

	if values, ok := tags["env"]; !ok {
		t.Error("expected 'env' tag key")
	} else {
		if len(values) != 1 || values[0] != "prod" {
			t.Errorf("expected env values [prod], got %v", values)
		}
	}
}

func TestLoad_Tags_Empty(t *testing.T) {
	// 验证不配置 tags 时为空 map
	content := `
[cloudwatch]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"
project_id = "org-test"
region = "cn-bj2"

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

	if cfg.Scrape[0].Tags != nil {
		t.Errorf("expected nil tags when not configured, got %v", cfg.Scrape[0].Tags)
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

func TestCredentialConfig_String(t *testing.T) {
	cred := CredentialConfig{
		PublicKey:  "abcd1234567890",
		PrivateKey: "secretkey123456",
		ProjectId:  "org-test",
		Region:     "cn-bj2",
	}

	str := cred.String()

	// 验证敏感字段被遮蔽
	if contains(str, "1234567890") {
		t.Error("PublicKey should be masked but full key is visible")
	}
	if contains(str, "secretkey123456") {
		t.Error("PrivateKey should be masked but full key is visible")
	}
	if !contains(str, "abcd***") {
		t.Error("PublicKey should show first 4 chars + ***")
	}
	if !contains(str, "PrivateKey=***") {
		t.Error("PrivateKey should be completely masked")
	}
	// 验证非敏感字段正常显示
	if !contains(str, "org-test") || !contains(str, "cn-bj2") {
		t.Error("Non-sensitive fields should be visible")
	}
}

func TestCredentialConfig_MarshalJSON(t *testing.T) {
	cred := CredentialConfig{
		PublicKey:  "real_public_key",
		PrivateKey: "real_private_key",
		ProjectId:  "org-test",
		Region:     "test",
	}

	jsonData, err := json.Marshal(cred)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}

	jsonStr := string(jsonData)

	// 验证敏感字段被遮蔽
	if contains(jsonStr, "real_public_key") {
		t.Error("PublicKey should be redacted in JSON")
	}
	if contains(jsonStr, "real_private_key") {
		t.Error("PrivateKey should be redacted in JSON")
	}
	if !contains(jsonStr, "[REDACTED]") {
		t.Error("Should contain [REDACTED] marker")
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > len(substr) &&
		(s[:len(substr)] == substr || s[len(s)-len(substr):] == substr ||
		len(s) > len(substr)+1 && containsMiddle(s, substr)))
}

func containsMiddle(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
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
