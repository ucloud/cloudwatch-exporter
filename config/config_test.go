package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoad_Success(t *testing.T) {
	content := `
[server]
listen = ":9105"

[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "test_public_key"
private_key = "test_private_key"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu_usage"]
project_id = "org-test"
region = "cn-bj2"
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
	if cfg.DataSource.Endpoint != "https://api.ucloud.cn" {
		t.Errorf("expected endpoint https://api.ucloud.cn, got %s", cfg.DataSource.Endpoint)
	}
	if len(cfg.Scrape) != 1 {
		t.Fatalf("expected 1 scrape item, got %d", len(cfg.Scrape))
	}
	if cfg.Scrape[0].ProductKey != "cvm" {
		t.Errorf("expected product_key cvm, got %s", cfg.Scrape[0].ProductKey)
	}
	if cfg.Scrape[0].ProjectId != "org-test" {
		t.Errorf("expected scrape project_id org-test, got %s", cfg.Scrape[0].ProjectId)
	}
	if cfg.Scrape[0].Region != "cn-bj2" {
		t.Errorf("expected scrape region cn-bj2, got %s", cfg.Scrape[0].Region)
	}
}

func TestLoad_ApplyDefaults(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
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
	if cfg.DataSource.TimeoutMs != 30000 {
		t.Errorf("expected default timeout_ms 30000, got %d", cfg.DataSource.TimeoutMs)
	}
	if cfg.DataSource.Concurrency != 20 {
		t.Errorf("expected default concurrency 20, got %d", cfg.DataSource.Concurrency)
	}
	if cfg.Poller.StaleMultiplier != 3 {
		t.Errorf("expected default stale_multiplier 3, got %d", cfg.Poller.StaleMultiplier)
	}
	if cfg.Poller.SyncResourcesIntervalSec != 600 {
		t.Errorf("expected default sync_resources_interval_sec 600, got %d", cfg.Poller.SyncResourcesIntervalSec)
	}
}

func TestLoad_ConcurrencyLimit(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"
concurrency = 50  # 超过最大值 20

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	// 验证 concurrency 被限制为最大值 20
	if cfg.DataSource.Concurrency != 20 {
		t.Errorf("expected concurrency capped at 20, got %d", cfg.DataSource.Concurrency)
	}
}

func TestLoad_EnvOverride(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "toml_public"
private_key = "toml_private"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	// 设置环境变量
	os.Setenv("PUBLIC_KEY", "env_public")
	os.Setenv("PRIVATE_KEY", "env_private")
	defer func() {
		os.Unsetenv("PUBLIC_KEY")
		os.Unsetenv("PRIVATE_KEY")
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
[data_source]
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`,
			wantErr: "data_source.endpoint is required",
		},
		{
			name: "missing public_key",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`,
			wantErr: "credential.public_key is required",
		},
		{
			name: "empty scrape",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
`,
			wantErr: "at least one [[scrape]] entry is required",
		},
		{
			name: "scrape missing product_key",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`,
			wantErr: "scrape[0].product_key is required",
		},
		{
			name: "scrape missing resource_ids",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`,
			wantErr: "scrape[0].resource_ids is required when all_resource_id=false",
		},
		{
			name: "label_aliases empty source name",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
label_aliases = { "" = "zone" }
`,
			wantErr: `scrape[0].label_aliases: source name must not be empty`,
		},
		{
			name: "label_aliases empty target name",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
label_aliases = { az = "" }
`,
			wantErr: `scrape[0].label_aliases[az]: target name "" must be a valid label name (^[a-zA-Z_][a-zA-Z0-9_]*$)`,
		},
		{
			name: "label_aliases reserved __ target name",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
label_aliases = { AZ = "__az" }
`,
			wantErr: `scrape[0].label_aliases[AZ]: target name "__az" must not use the reserved "__" prefix`,
		},
		{
			name: "label_aliases invalid target name",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
label_aliases = { az = "1zone" }
`,
			wantErr: `scrape[0].label_aliases[az]: target name "1zone" must be a valid label name (^[a-zA-Z_][a-zA-Z0-9_]*$)`,
		},
		{
			name: "label_aliases duplicate target name",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
label_aliases = { az = "zone", az2 = "zone" }
`,
			wantErr: `scrape[0].label_aliases[az2]: duplicate target name "zone" (already used by "az")`,
		},
		{
			name: "label_aliases conflicts with builtin label",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
label_aliases = { az = "region" }
`,
			wantErr: `scrape[0].label_aliases[az]: target name "region" is reserved (built-in label or related-resource label); to rename a related-resource label, put it on the left-hand side`,
		},
		{
			name: "label_aliases target collides with derived source_resource_id",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip"]
label_aliases = { az = "source_resource_id" }
`,
			wantErr: `scrape[0].label_aliases[az]: target name "source_resource_id" is reserved (built-in label or related-resource label); to rename a related-resource label, put it on the left-hand side`,
		},
		{
			name: "label_aliases target collides with derived source_resource_name",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip"]
label_aliases = { az = "source_resource_name" }
`,
			wantErr: `scrape[0].label_aliases[az]: target name "source_resource_name" is reserved (built-in label or related-resource label); to rename a related-resource label, put it on the left-hand side`,
		},
		{
			name: "related_resources self reference",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["ulb"]
`,
			wantErr: `scrape[0].related_resources: "ulb" must not equal product_key`,
		},
		{
			name: "related_resources duplicate",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip", "eip"]
`,
			wantErr: `scrape[0].related_resources: duplicate product key "eip"`,
		},
		{
			name: "related_resources empty entry",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip", ""]
`,
			wantErr: `scrape[0].related_resources: product key must not be empty`,
		},
		{
			name: "empty resource_id",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["", "uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`,
			wantErr: `scrape[0].resource_ids: resource id must not be empty`,
		},
		{
			name: "duplicate resource_ids",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1", "uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`,
			wantErr: `scrape[0].resource_ids: duplicate resource id "uhost-1"`,
		},
		{
			name: "merged related target with conflicting label_aliases",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["conn"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip"]
label_aliases = { "source_resource_id" = "ulb_id" }
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-2"]
metrics = ["conn"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip"]
label_aliases = { "source_resource_id" = "ulb_id_2" }
`,
			wantErr: `scrape[1].label_aliases[source_resource_id]: "ulb_id_2" conflicts with scrape[0] ("ulb_id"); the merged related target (ulb + eip) uses scrape[0]'s alias table`,
		},
		{
			name: "duplicate scrape entries",
			content: `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`,
			wantErr: "scrape[1] is identical to scrape[0]; remove the duplicate",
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

// 同一产品拆成多条（指标/资源范围不同）不算重复，只有完全相同的条目才报错
func TestLoad_DuplicateScrape_AllowsSplitEntries(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-2"]
metrics = ["mem"]
project_id = "org-test"
region = "cn-bj2"
`
	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	if _, err := Load(tmpFile); err != nil {
		t.Fatalf("expected split entries to be allowed, got %v", err)
	}
}

// 空 slice/map 与未配置等价：显式写 [] 和完全不写是同一份配置
func TestValidateNoDuplicateScrape_EmptyEqualsAbsent(t *testing.T) {
	items := []ScrapeItem{
		{
			ProductKey: "ulb", ResourceIds: []string{"ulb-1"}, Metrics: []string{"cpu"},
			ProjectId: "org-a", Region: "cn-bj2", RelatedResources: []string{},
		},
		{
			ProductKey: "ulb", ResourceIds: []string{"ulb-1"}, Metrics: []string{"cpu"},
			ProjectId: "org-a", Region: "cn-bj2",
		},
	}

	if err := validateNoDuplicateScrape(items); err == nil {
		t.Error("expected an empty slice and an absent field to count as identical")
	}
}

// 同一关联目标由多条配置合并时，后续条目的别名只要被生效的那份表覆盖就允许
func TestLoad_MergedRelatedTargetAliases_ConsistentAllowed(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["conn"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip"]
label_aliases = { "source_resource_id" = "ulb_id", "az" = "zone" }
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-2"]
metrics = ["conn"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip"]
label_aliases = { "az" = "zone" }
`
	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	if _, err := Load(tmpFile); err != nil {
		t.Fatalf("expected consistent aliases to be allowed, got %v", err)
	}
}

// 合并目标的后续条目里，生效表没有的别名不算冲突（它仍作用于该条目独有的关联目标）
func TestLoad_MergedRelatedTargetAliases_ExtraAliasAllowed(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"
[credential]
public_key = "pk"
private_key = "sk"
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["conn"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip"]
label_aliases = { "source_resource_id" = "ulb_id" }
[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-2"]
metrics = ["conn"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip", "fip"]
label_aliases = { "fip_tag" = "fip_out" }
`
	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	if _, err := Load(tmpFile); err != nil {
		t.Fatalf("expected an extra alias on the later entry to be allowed, got %v", err)
	}
}

func TestLoad_Tags(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu_usage"]
project_id = "org-test"
region = "cn-bj2"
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
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu_usage"]
project_id = "org-test"
region = "cn-bj2"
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

func TestLoad_LabelAliases(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu_usage"]
project_id = "org-test"
region = "cn-bj2"
label_aliases = { AZ = "az", resource_id = "id" }
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	// 源名大小写敏感、原样保留（大写源名用于匹配上游的大写 key）
	aliases := cfg.Scrape[0].LabelAliases
	if len(aliases) != 2 {
		t.Fatalf("expected 2 aliases, got %d: %v", len(aliases), aliases)
	}
	if got := aliases["AZ"]; got != "az" {
		t.Errorf("expected AZ -> az, got %q", got)
	}
	if got := aliases["resource_id"]; got != "id" {
		t.Errorf("expected resource_id -> id, got %q", got)
	}
}

func TestLoad_LabelAliases_NonLegacySourceNames(t *testing.T) {
	// 源名只是查找键，允许上游可能返回的任意 key（含 -、.、/），
	// 否则「用别名归一化上游怪 key」这条用途就无路可走
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu_usage"]
project_id = "org-test"
region = "cn-bj2"
label_aliases = { "my-tag" = "my_tag", "k8s.io/node" = "node" }
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	aliases := cfg.Scrape[0].LabelAliases
	if got := aliases["my-tag"]; got != "my_tag" {
		t.Errorf("expected my-tag -> my_tag, got %q", got)
	}
	if got := aliases["k8s.io/node"]; got != "node" {
		t.Errorf("expected k8s.io/node -> node, got %q", got)
	}
}

func TestLoad_LabelAliases_Empty(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "cvm"
resource_ids = ["uhost-1"]
metrics = ["cpu_usage"]
project_id = "org-test"
region = "cn-bj2"
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.Scrape[0].LabelAliases != nil {
		t.Errorf("expected nil label_aliases when not configured, got %v", cfg.Scrape[0].LabelAliases)
	}
}

func TestLoad_AllResourceId(t *testing.T) {
	// all_resource_id=true 时可以不填 resource_ids
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "uhost"
all_resource_id = true
metrics = ["cpu_usage"]
project_id = "org-test"
region = "cn-bj2"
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
	if !cfg.Scrape[0].AllResourceId {
		t.Error("expected AllResourceId=true")
	}
	if len(cfg.Scrape[0].ResourceIds) != 0 {
		t.Errorf("expected empty resource_ids, got %v", cfg.Scrape[0].ResourceIds)
	}
}

func TestLoad_RelatedResources(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["ulb_..."]

project_id = "org-test"
region = "cn-bj2"
related_resources = ["ulbserver", "eip"]
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	got := cfg.Scrape[0].RelatedResources
	if len(got) != 2 || got[0] != "ulbserver" || got[1] != "eip" {
		t.Errorf("expected related_resources [ulbserver eip], got %v", got)
	}
}

func TestLoad_RelatedResources_Empty(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["ulb_..."]

project_id = "org-test"
region = "cn-bj2"
`

	tmpFile := createTempConfig(t, content)
	defer os.Remove(tmpFile)

	cfg, err := Load(tmpFile)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if len(cfg.Scrape[0].RelatedResources) != 0 {
		t.Errorf("expected no related_resources, got %v", cfg.Scrape[0].RelatedResources)
	}
}

// 产品类型兜底：product_key -> 数字类型
func TestLoad_ProductTypes(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[product_types]
ulb = 11
nlb = 365

[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
related_resources = ["eip"]
`

	cfg, err := Load(createTempConfig(t, content))
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if len(cfg.ProductTypes) != 2 {
		t.Fatalf("expected 2 product types, got %v", cfg.ProductTypes)
	}
	if cfg.ProductTypes["ulb"] != 11 {
		t.Errorf("expected ulb=11, got %d", cfg.ProductTypes["ulb"])
	}
	if cfg.ProductTypes["nlb"] != 365 {
		t.Errorf("expected nlb=365, got %d", cfg.ProductTypes["nlb"])
	}
}

// 不配 product_types 时应为空，且不影响加载
func TestLoad_ProductTypes_Empty(t *testing.T) {
	content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`

	cfg, err := Load(createTempConfig(t, content))
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if len(cfg.ProductTypes) != 0 {
		t.Errorf("expected no product types, got %v", cfg.ProductTypes)
	}
}

// 产品类型兜底的校验：标识非空、类型为正整数
func TestLoad_ProductTypes_ValidationErrors(t *testing.T) {
	tests := []struct {
		name        string
		productType string
		wantErr     string
	}{
		{
			name:        "类型为 0",
			productType: `ulb = 0`,
			wantErr:     "product_types.ulb: product type must be a positive integer, got 0",
		},
		{
			name:        "类型为负数",
			productType: `ulb = -1`,
			wantErr:     "product_types.ulb: product type must be a positive integer, got -1",
		},
		{
			name:        "标识为空",
			productType: `"" = 11`,
			wantErr:     "product_types: product key must not be empty",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			content := `
[data_source]
endpoint = "https://api.ucloud.cn"

[credential]
public_key = "pk"
private_key = "sk"

[product_types]
` + tt.productType + `

[[scrape]]
product_key = "ulb"
resource_ids = ["ulb-1"]
metrics = ["cpu"]
project_id = "org-test"
region = "cn-bj2"
`

			_, err := Load(createTempConfig(t, content))
			if err == nil {
				t.Fatal("expected a validation error")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("expected error containing %q, got %q", tt.wantErr, err.Error())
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

func TestCredentialConfig_String(t *testing.T) {
	cred := CredentialConfig{
		PublicKey:  "abcd1234567890",
		PrivateKey: "secretkey123456",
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
}

func TestCredentialConfig_MarshalJSON(t *testing.T) {
	cred := CredentialConfig{
		PublicKey:  "real_public_key",
		PrivateKey: "real_private_key",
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
