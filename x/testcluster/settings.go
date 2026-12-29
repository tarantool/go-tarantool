package testcluster

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/tarantool/go-tarantool/v3/x/testcluster/internal/topology"
)

// settings are the parts of Spec that can be changed by Update. A value is
// never modified after it is assigned to Cluster.settings.
type settings struct {
	// config is a normalized Spec.Config.
	config      map[string]any
	replicasets []topology.Replicaset
}

func (c *Cluster) currentSettings() settings {
	c.settingsMu.Lock()
	defer c.settingsMu.Unlock()

	return c.settings
}

// writeFiles replaces the files of the cluster. The previous version of the
// configuration is left as config.<number>.yaml.
func (c *Cluster) writeFiles(files map[string][]byte) error {
	for name, data := range files {
		if err := c.writeFile(name, data); err != nil {
			return fmt.Errorf("failed to write the configuration: %w", err)
		}
	}

	return nil
}

func (c *Cluster) writeFile(name string, data []byte) error {
	path := filepath.Join(c.Dir(), name)

	if name == configFile {
		c.configs++
		if c.configs > 1 {
			ext := filepath.Ext(path)
			previous := fmt.Sprintf("%s.%d%s", strings.TrimSuffix(path, ext), c.configs-1, ext)
			current, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if err := os.WriteFile(previous, current, 0o600); err != nil {
				return err
			}
		}
	}

	// An instance may be starting right now, so the file is replaced at once.
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}

	return os.Rename(tmp, path)
}
