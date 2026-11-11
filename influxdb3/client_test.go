/*
 The MIT License

 Permission is hereby granted, free of charge, to any person obtaining a copy
 of this software and associated documentation files (the "Software"), to deal
 in the Software without restriction, including without limitation the rights
 to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 copies of the Software, and to permit persons to whom the Software is
 furnished to do so, subject to the following conditions:

 The above copyright notice and this permission notice shall be included in
 all copies or substantial portions of the Software.

 THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 THE SOFTWARE.
*/

package influxdb3

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/InfluxCommunity/influxdb3-go/v2/influxdb3/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Run scripts/generate-self-signed-cert.sh to generate test certificates.
func TestMain(m *testing.M) {
	if err := ensureTestCertificates(); err != nil {
		fmt.Fprintf(os.Stderr, "failed to generate test certificates: %v\n", err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}

// ensureTestCertificates generates the certificates used by the TLS/mTLS
// tests (see testdata/certificates) if they are not already present.
func ensureTestCertificates() error {
	requiredFiles := []string{
		influxdbServerCertFile,
		influxdbP12,
		influxdbKeyFile,
		otherServerCertFile,
		otherKeyFile,
		otherCertP12,
		clientCertFile,
		clientKeyFile,
		clientCertP12,
	}

	allExist := true
	for _, f := range requiredFiles {
		if _, err := os.Stat(f); err != nil {
			allExist = false
			break
		}
	}
	if allExist {
		return nil
	}

	scriptPath := filepath.Join("..", "scripts", "generate-self-signed-cert.sh")
	if _, err := os.Stat(scriptPath); err != nil {
		return fmt.Errorf("certificate generation script not found at %s: %w", scriptPath, err)
	}

	cmd := exec.Command("bash", scriptPath) // #nosec G204
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("running %s: %w", scriptPath, err)
	}

	return nil
}

func TestNew(t *testing.T) {
	_, err := New(ClientConfig{})
	require.Error(t, err)
	assert.Equal(t, "empty host", err.Error())

	c, err := New(ClientConfig{Host: "http://localhost:8086"})
	require.Nil(t, c)
	assert.Error(t, err)
	assert.ErrorContains(t, err, "no token specified")

	c, err = New(ClientConfig{Host: "localhost\n", Token: "my-token"})
	require.Nil(t, c)
	if assert.Error(t, err) {
		expectedMessage := "parsing host URL:"
		assert.True(t, strings.HasPrefix(err.Error(), expectedMessage), "\nexpected prefix : %s\nactual message  : %s", expectedMessage, err.Error())
	}

	c, err = New(ClientConfig{Host: "http@localhost:8086", Token: "my-token"})
	require.Nil(t, c)
	assert.Error(t, err)
	assert.Equal(t, "parsing host URL: parse \"http@localhost:8086/\": first path segment in URL cannot contain colon", err.Error())

	c, err = New(ClientConfig{Host: "http://localhost:8086", Token: "my-token"})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, "http://localhost:8086", c.config.Host)
	assert.Equal(t, "http://localhost:8086/api/", c.apiURL.String())
	assert.Equal(t, "Token my-token", c.authorization)

	c, err = New(ClientConfig{Host: "http://localhost:8086", Token: "my-token", Organization: "my-org", Database: "my-database"})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, "Token my-token", c.authorization)
	assert.Equal(t, "my-database", c.config.Database)
	assert.Equal(t, "my-org", c.config.Organization)
	assert.EqualValues(t, DefaultWriteOptions, *c.config.WriteOptions)

	c, err = New(ClientConfig{
		Host:         "http://localhost:8086",
		Token:        "my-token",
		AuthScheme:   "my-auth-scheme",
		Organization: "my-org",
		Database:     "my-database",
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, "my-auth-scheme my-token", c.authorization)
	assert.Equal(t, "my-database", c.config.Database)
	assert.Equal(t, "my-org", c.config.Organization)
	assert.EqualValues(t, DefaultWriteOptions, *c.config.WriteOptions)
}

func TestNewWithCertificates(t *testing.T) {
	// Valid certificates.
	certFilePath := filepath.Join("testdata", "valid_certs.pem")
	c, err := New(ClientConfig{
		Host:             "https://localhost:8086",
		Token:            "my-token",
		SSLRootsFilePath: certFilePath,
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, certFilePath, c.config.SSLRootsFilePath)

	// Invalid certificates.
	certFilePath = filepath.Join("testdata", "invalid_certs.pem")
	c, err = New(ClientConfig{
		Host:             "https://localhost:8086",
		Token:            "my-token",
		SSLRootsFilePath: certFilePath,
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, certFilePath, c.config.SSLRootsFilePath)

	// Missing certificates file.
	certFilePath = filepath.Join("testdata", "non-existing-file")
	c, err = New(ClientConfig{
		Host:             "https://localhost:8086",
		Token:            "my-token",
		SSLRootsFilePath: certFilePath,
	})
	assert.Nil(t, c)
	require.Error(t, err)
	assert.Regexp(t, `error reading testdata[/\\]non\-existing\-file`, err.Error())
}

func TestNewWithIncorrectClientCertificatesSetting(t *testing.T) {
	type Test struct {
		clientCert   string
		clientKey    string
		expectedFail bool
	}

	tests := []Test{
		{clientCert: "path/to/client.crt", clientKey: "path/to/client.key", expectedFail: false},
		{clientCert: "path/to/client.pem", clientKey: "path/to/client.key", expectedFail: false},
		{clientCert: "path/to/client.cert", clientKey: "path/to/client.key", expectedFail: false},

		{clientCert: "path/to/client.p12", clientKey: "", expectedFail: false},
		{clientCert: "path/to/client.pfx", clientKey: "", expectedFail: false},

		{clientCert: "path/to/client.crt", clientKey: "", expectedFail: true},
		{clientCert: "path/to/client.pem", clientKey: "", expectedFail: true},
		{clientCert: "path/to/client.cert", clientKey: "", expectedFail: true},
	}

	for _, test := range tests {
		_, err := New(ClientConfig{
			Host:                  "https://localhost:8086",
			Token:                 "my-token",
			ClientCertificatePath: test.clientCert,
			ClientKeyPath:         test.clientKey,
		})

		if test.expectedFail {
			require.Error(t, err)
			assert.Contains(t, `client key file is required`, err.Error())
		} else {
			assert.NotContains(t, `client key file is required`, err.Error())
		}
	}
}

func TestNewWithProxy(t *testing.T) {
	defer func() {
		// Cleanup: unset proxy.
		os.Unsetenv("HTTPS_PROXY")
	}()

	// Invalid proxy url.
	c, err := New(ClientConfig{
		Host:  "http://localhost:8086",
		Token: "my-token",
		Proxy: "http://proxy:invalid-port",
	})
	assert.Nil(t, c)
	require.Error(t, err)
	assert.ErrorContains(t, err, "parsing proxy URL")

	// Valid proxy url.
	c, err = New(ClientConfig{
		Host:  "http://localhost:8086",
		Token: "my-token",
		Proxy: "http://proxy:8888",
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, "http://proxy:8888", c.config.Proxy)

	// Valid proxy url with HTTPS_PROXY env already set.
	//nolint:usetesting
	setEnvErr := os.Setenv("HTTPS_PROXY", "http://another-proxy:8888")
	if setEnvErr != nil {
		t.Fatal(setEnvErr)
	}
	c, err = New(ClientConfig{
		Host:  "http://localhost:8086",
		Token: "my-token",
		Proxy: "http://proxy:8888",
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, "http://proxy:8888", c.config.Proxy)
}

func TestNewWithDefaults(t *testing.T) {
	// Test default timeout.
	c, err := New(ClientConfig{
		Host:  "http://localhost:8086",
		Token: "my-token",
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, defaultTimeout, c.config.HTTPClient.Timeout)
	transport, ok := c.config.HTTPClient.Transport.(*http.Transport)
	assert.True(t, ok)
	assert.Equal(t, defaultIdleConnectionTimeout, transport.IdleConnTimeout)
	assert.Equal(t, defaultMaxIdleConnections, transport.MaxIdleConns)
	assert.Equal(t, defaultMaxIdleConnections, transport.MaxIdleConnsPerHost)
}

func TestNewWithTimeout(t *testing.T) {
	// Test no timeout.
	c, err := New(ClientConfig{
		Host:    "http://localhost:8086",
		Token:   "my-token",
		Timeout: -1, // no timeout
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, time.Duration(0), c.config.HTTPClient.Timeout)

	// Test Timeout set.
	timeout := 123 * time.Second
	c, err = New(ClientConfig{
		Host:    "http://localhost:8086",
		Token:   "my-token",
		Timeout: timeout,
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, timeout, c.config.HTTPClient.Timeout)

	// Test WriteTimeout set to no timeout.
	// WriteTimeout takes precedence over deprecated Timeout.
	c, err = New(ClientConfig{
		Host:         "http://localhost:8086",
		Token:        "my-token",
		Timeout:      timeout,
		WriteTimeout: -1, // no timeout
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, time.Duration(0), c.config.HTTPClient.Timeout)

	// Test Timeout set with custom client.
	customClient := http.Client{Timeout: 456 * time.Second}
	c, err = New(ClientConfig{
		Host:       "http://localhost:8086",
		Token:      "my-token",
		HTTPClient: &customClient,
		Timeout:    timeout,
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, timeout, c.config.HTTPClient.Timeout)
}

func TestNewDoesNotMutateProvidedHTTPClient(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "")
	os.Unsetenv("HTTPS_PROXY")

	originalTimeout := 456 * time.Second
	originalIdleConnectionTimeout := 789 * time.Second
	originalTransport := &http.Transport{IdleConnTimeout: originalIdleConnectionTimeout}
	originalClient := &http.Client{
		Timeout:   originalTimeout,
		Transport: originalTransport,
	}
	idleConnectionTimeout := 321 * time.Second

	c, err := New(ClientConfig{
		Host:                  "http://localhost:8086",
		Token:                 "my-token",
		HTTPClient:            originalClient,
		IdleConnectionTimeout: idleConnectionTimeout,
		Proxy:                 "http://proxy:8888",
	})
	require.NoError(t, err)
	require.NotNil(t, c)

	assert.NotSame(t, originalClient, c.config.HTTPClient)
	assert.Same(t, originalTransport, originalClient.Transport)
	assert.Equal(t, originalIdleConnectionTimeout, originalTransport.IdleConnTimeout)
	assert.Nil(t, originalTransport.Proxy)

	configuredTransport, ok := c.config.HTTPClient.Transport.(*http.Transport)
	require.True(t, ok)
	assert.NotSame(t, originalTransport, configuredTransport)
	assert.Equal(t, idleConnectionTimeout, configuredTransport.IdleConnTimeout)
	require.NotNil(t, configuredTransport.Proxy)
	proxyURL, err := configuredTransport.Proxy(&http.Request{URL: &url.URL{Scheme: "http", Host: "example.com"}})
	require.NoError(t, err)
	assert.Equal(t, "proxy:8888", proxyURL.Host)
}

func TestNewWithIdleConnectionTimeout(t *testing.T) {
	// Test no IdleConnectionTimeout.
	c, err := New(ClientConfig{
		Host:                  "http://localhost:8086",
		Token:                 "my-token",
		IdleConnectionTimeout: -1, // no timeout
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	transport, ok := c.config.HTTPClient.Transport.(*http.Transport)
	assert.True(t, ok)
	assert.Equal(t, time.Duration(0), transport.IdleConnTimeout)

	// Test IdleConnectionTimeout set.
	timeout := 123 * time.Second
	c, err = New(ClientConfig{
		Host:                  "http://localhost:8086",
		Token:                 "my-token",
		IdleConnectionTimeout: timeout,
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	transport, ok = c.config.HTTPClient.Transport.(*http.Transport)
	assert.True(t, ok)
	assert.Equal(t, timeout, transport.IdleConnTimeout)

	// Test IdleConnectionTimeout set with custom client.
	customClient := http.Client{Timeout: 456 * time.Second}
	c, err = New(ClientConfig{
		Host:                  "http://localhost:8086",
		Token:                 "my-token",
		HTTPClient:            &customClient,
		IdleConnectionTimeout: timeout,
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	transport, ok = c.config.HTTPClient.Transport.(*http.Transport)
	assert.True(t, ok)
	assert.Equal(t, timeout, transport.IdleConnTimeout)
}

func TestNewWithMaxIdleConnections(t *testing.T) {
	// Test no MaxIdleConnections.
	c, err := New(ClientConfig{
		Host:               "http://localhost:8086",
		Token:              "my-token",
		MaxIdleConnections: -1, // no limit
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	transport, ok := c.config.HTTPClient.Transport.(*http.Transport)
	assert.True(t, ok)
	assert.Equal(t, 0, transport.MaxIdleConns)
	assert.Equal(t, 0, transport.MaxIdleConnsPerHost)

	// Test MaxIdleConnections set.
	value := 123
	c, err = New(ClientConfig{
		Host:               "http://localhost:8086",
		Token:              "my-token",
		MaxIdleConnections: value,
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	transport, ok = c.config.HTTPClient.Transport.(*http.Transport)
	assert.True(t, ok)
	assert.Equal(t, value, transport.MaxIdleConns)
	assert.Equal(t, value, transport.MaxIdleConnsPerHost)

	// Test  set with custom client.
	customClient := http.Client{Transport: &http.Transport{
		MaxIdleConns:        1,
		MaxIdleConnsPerHost: 1,
	}}
	c, err = New(ClientConfig{
		Host:               "http://localhost:8086",
		Token:              "my-token",
		HTTPClient:         &customClient,
		MaxIdleConnections: value,
	})
	require.NoError(t, err)
	assert.NotNil(t, c)
	transport, ok = c.config.HTTPClient.Transport.(*http.Transport)
	assert.True(t, ok)
	assert.Equal(t, value, transport.MaxIdleConns)
	assert.Equal(t, value, transport.MaxIdleConnsPerHost)
}

func TestURLs(t *testing.T) {
	urls := []struct {
		HostURL      string
		serverAPIURL string
	}{
		{"http://host:8086", "http://host:8086/api/"},
		{"http://host:8086/", "http://host:8086/api/"},
		{"http://host:8086/path", "http://host:8086/path/api/"},
		{"http://host:8086/path/", "http://host:8086/path/api/"},
		{"http://host:8086/path1/path2/path3", "http://host:8086/path1/path2/path3/api/"},
		{"http://host:8086/path1/path2/path3/", "http://host:8086/path1/path2/path3/api/"},
		{"http://[2001:db8::1]/", "http://[2001:db8::1]/api/"},
		{"https://[2001:db8:a0b:12f0::1%25eth0]:15000/", "https://[2001:db8:a0b:12f0::1%25eth0]:15000/api/"},
		{"https://[fe80::1%25eth%250]:15000", "https://[fe80::1%25eth%250]:15000/api/"},
		{"https://[fe80::1%25eth%200]:15000", "https://[fe80::1%25eth%200]:15000/api/"},
		// IPv6 addresses with a port must be enclosed in square brackets.
		{"http://[2001:db8::1]:8080/", "http://[2001:db8::1]:8080/api/"},
	}
	for _, turl := range urls {
		t.Run(turl.HostURL, func(t *testing.T) {
			c, err := New(ClientConfig{Host: turl.HostURL, Token: "my-token"})
			require.NoError(t, err)
			assert.Equal(t, turl.HostURL, c.config.Host)
			assert.Equal(t, turl.serverAPIURL, c.apiURL.String())
		})
	}
}

func TestNewRejectsUnbracketedIPv6Host(t *testing.T) {
	client, err := New(ClientConfig{Host: "http://2001:db8::1:8080/", Token: "my-token"})
	require.ErrorContains(t, err, "parsing host URL")
	assert.Nil(t, client)
}

func TestNewFromConnectionString(t *testing.T) {
	testCases := []struct {
		name string
		cs   string
		cfg  *ClientConfig
		err  string
	}{
		{
			name: "invalid URL",
			cs:   "|http::8086?token=abc?",
			err:  "cannot contain colon",
		},
		{
			name: "unsupported scheme",
			cs:   "host:8086",
			err:  "only http or https is supported",
		},
		{
			name: "no token",
			cs:   "https://host:8086",
			err:  "no token specified",
		},
		{
			name: "only token",
			cs:   "https://host:8086?token=abc",
			cfg: &ClientConfig{
				Host:         "https://host:8086",
				Token:        "abc",
				WriteOptions: &DefaultWriteOptions,
			},
		},
		{
			name: "basic",
			cs:   "https://host:8086?token=abc&org=my-org&database=my-db",
			cfg: &ClientConfig{
				Host:         "https://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &DefaultWriteOptions,
			},
		},
		{
			name: "with auth scheme",
			cs:   "https://host:8086?token=abc&authScheme=Custom&org=my-org&database=my-db",
			cfg: &ClientConfig{
				Host:         "https://host:8086",
				Token:        "abc",
				AuthScheme:   "Custom",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &DefaultWriteOptions,
			},
		},
		{
			name: "with write options",
			cs:   "https://host:8086?token=abc&org=my-org&database=my-db&precision=ms&gzipThreshold=64&writeNoSync=true",
			cfg: &ClientConfig{
				Host:         "https://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &WriteOptions{
					Precision:     Millisecond,
					GzipThreshold: 64,
					NoSync:        true,
					AcceptPartial: DefaultWriteOptions.AcceptPartial,
					UseV2Api:      DefaultWriteOptions.UseV2Api,
				},
			},
		},
		{
			name: "with writeAcceptPartial",
			cs:   "https://host:8086?token=abc&org=my-org&database=my-db&writeAcceptPartial=true",
			cfg: &ClientConfig{
				Host:         "https://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &WriteOptions{
					Precision:     DefaultWriteOptions.Precision,
					GzipThreshold: DefaultWriteOptions.GzipThreshold,
					NoSync:        DefaultWriteOptions.NoSync,
					AcceptPartial: true,
					UseV2Api:      DefaultWriteOptions.UseV2Api,
				},
			},
		},
		{
			name: "with writeUseV2Api",
			cs:   "https://host:8086?token=abc&org=my-org&database=my-db&writeUseV2Api=true",
			cfg: &ClientConfig{
				Host:         "https://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &WriteOptions{
					Precision:     DefaultWriteOptions.Precision,
					GzipThreshold: DefaultWriteOptions.GzipThreshold,
					NoSync:        DefaultWriteOptions.NoSync,
					AcceptPartial: DefaultWriteOptions.AcceptPartial,
					UseV2Api:      true,
				},
			},
		},
		{
			name: "with precision long value - second",
			cs:   "https://host:8086?token=abc&org=my-org&database=my-db&precision=second",
			cfg: &ClientConfig{
				Host:         "https://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &WriteOptions{
					GzipThreshold: DefaultWriteOptions.GzipThreshold,
					Precision:     Second,
					AcceptPartial: DefaultWriteOptions.AcceptPartial,
					UseV2Api:      DefaultWriteOptions.UseV2Api,
				},
			},
		},
		{
			name: "with precision long value - microsecond",
			cs:   "https://host:8086?token=abc&org=my-org&database=my-db&precision=microsecond",
			cfg: &ClientConfig{
				Host:         "https://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &WriteOptions{
					GzipThreshold: DefaultWriteOptions.GzipThreshold,
					Precision:     Microsecond,
					AcceptPartial: DefaultWriteOptions.AcceptPartial,
					UseV2Api:      DefaultWriteOptions.UseV2Api,
				},
			},
		},
		{
			name: "invalid gzip threshold",
			cs:   "https://host:8086?token=abc&gzipThreshold=a0",
			err:  "invalid syntax",
		},
		{
			name: "invalid writeNoSync",
			cs:   "https://host:8086?token=abc&writeNoSync=truuu",
			err:  "invalid syntax",
		},
		{
			name: "invalid writeAcceptPartial",
			cs:   "https://host:8086?token=abc&writeAcceptPartial=truuu",
			err:  "invalid syntax",
		},
		{
			name: "invalid writeUseV2Api",
			cs:   "https://host:8086?token=abc&writeUseV2Api=truuu",
			err:  "invalid syntax",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewFromConnectionString(tc.cs)
			if tc.err != "" {
				assert.Error(t, err)
				assert.ErrorContains(t, err, tc.err)
			} else {
				require.NoError(t, err)
				assert.NotNil(t, c)
				assert.Equal(t, tc.cfg.Host, c.config.Host)
				assert.Equal(t, tc.cfg.Token, c.config.Token)
				assert.Equal(t, tc.cfg.AuthScheme, c.config.AuthScheme)
				assert.Equal(t, tc.cfg.Organization, c.config.Organization)
				assert.Equal(t, tc.cfg.Database, c.config.Database)
				assert.Equal(t, tc.cfg.WriteOptions, c.config.WriteOptions)
			}
		})
	}
}

func TestNewFromEnv(t *testing.T) {
	testCases := []struct {
		name string
		vars map[string]string
		cfg  *ClientConfig
		err  string
	}{
		{
			name: "no host",
			vars: map[string]string{},
			err:  "empty host",
		},
		{
			name: "no token",
			vars: map[string]string{
				"INFLUX_HOST": "http://host:8086",
			},
			err: "no token specified",
		},
		{
			name: "minimal",
			vars: map[string]string{
				"INFLUX_HOST":  "http://host:8086",
				"INFLUX_TOKEN": "abc",
			},
			cfg: &ClientConfig{
				Host:         "http://host:8086",
				Token:        "abc",
				WriteOptions: &DefaultWriteOptions,
			},
		},
		{
			name: "basic",
			vars: map[string]string{
				"INFLUX_HOST":     "http://host:8086",
				"INFLUX_TOKEN":    "abc",
				"INFLUX_ORG":      "my-org",
				"INFLUX_DATABASE": "my-db",
			},
			cfg: &ClientConfig{
				Host:         "http://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &DefaultWriteOptions,
			},
		},
		{
			name: "with auth scheme",
			vars: map[string]string{
				"INFLUX_HOST":        "http://host:8086",
				"INFLUX_TOKEN":       "abc",
				"INFLUX_AUTH_SCHEME": "Custom",
				"INFLUX_ORG":         "my-org",
				"INFLUX_DATABASE":    "my-db",
			},
			cfg: &ClientConfig{
				Host:         "http://host:8086",
				Token:        "abc",
				AuthScheme:   "Custom",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &DefaultWriteOptions,
			},
		},
		{
			name: "with write options",
			vars: map[string]string{
				"INFLUX_HOST":           "http://host:8086",
				"INFLUX_TOKEN":          "abc",
				"INFLUX_ORG":            "my-org",
				"INFLUX_DATABASE":       "my-db",
				"INFLUX_PRECISION":      "ms",
				"INFLUX_GZIP_THRESHOLD": "64",
				"INFLUX_WRITE_NO_SYNC":  "true",
			},
			cfg: &ClientConfig{
				Host:         "http://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &WriteOptions{
					Precision:     Millisecond,
					GzipThreshold: 64,
					NoSync:        true,
					AcceptPartial: DefaultWriteOptions.AcceptPartial,
					UseV2Api:      DefaultWriteOptions.UseV2Api,
				},
			},
		},
		{
			name: "with writeAcceptPartial env",
			vars: map[string]string{
				"INFLUX_HOST":                 "http://host:8086",
				"INFLUX_TOKEN":                "abc",
				"INFLUX_ORG":                  "my-org",
				"INFLUX_DATABASE":             "my-db",
				"INFLUX_WRITE_ACCEPT_PARTIAL": "true",
			},
			cfg: &ClientConfig{
				Host:         "http://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &WriteOptions{
					Precision:     DefaultWriteOptions.Precision,
					GzipThreshold: DefaultWriteOptions.GzipThreshold,
					NoSync:        DefaultWriteOptions.NoSync,
					AcceptPartial: true,
					UseV2Api:      DefaultWriteOptions.UseV2Api,
				},
			},
		},
		{
			name: "with writeUseV2Api env",
			vars: map[string]string{
				"INFLUX_HOST":             "http://host:8086",
				"INFLUX_TOKEN":            "abc",
				"INFLUX_ORG":              "my-org",
				"INFLUX_DATABASE":         "my-db",
				"INFLUX_WRITE_USE_V2_API": "true",
			},
			cfg: &ClientConfig{
				Host:         "http://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &WriteOptions{
					Precision:     DefaultWriteOptions.Precision,
					GzipThreshold: DefaultWriteOptions.GzipThreshold,
					NoSync:        DefaultWriteOptions.NoSync,
					AcceptPartial: DefaultWriteOptions.AcceptPartial,
					UseV2Api:      true,
				},
			},
		},
		{
			name: "with precision long value",
			vars: map[string]string{
				"INFLUX_HOST":      "http://host:8086",
				"INFLUX_TOKEN":     "abc",
				"INFLUX_ORG":       "my-org",
				"INFLUX_DATABASE":  "my-db",
				"INFLUX_PRECISION": "nanosecond",
			},
			cfg: &ClientConfig{
				Host:         "http://host:8086",
				Token:        "abc",
				Organization: "my-org",
				Database:     "my-db",
				WriteOptions: &WriteOptions{
					Precision:     Nanosecond,
					GzipThreshold: DefaultWriteOptions.GzipThreshold,
					NoSync:        DefaultWriteOptions.NoSync,
					AcceptPartial: DefaultWriteOptions.AcceptPartial,
					UseV2Api:      DefaultWriteOptions.UseV2Api,
				},
			},
		},
		{
			name: "invalid precision",
			vars: map[string]string{
				"INFLUX_HOST":      "http://host:8086",
				"INFLUX_TOKEN":     "abc",
				"INFLUX_PRECISION": "xs",
			},
			err: "unsupported precision",
		},
		{
			name: "invalid gzip threshold",
			vars: map[string]string{
				"INFLUX_HOST":           "http://host:8086",
				"INFLUX_TOKEN":          "abc",
				"INFLUX_GZIP_THRESHOLD": "a0",
			},
			err: "invalid syntax",
		},
		{
			name: "invalid writeNoSync env",
			vars: map[string]string{
				"INFLUX_HOST":          "http://host:8086",
				"INFLUX_TOKEN":         "abc",
				"INFLUX_WRITE_NO_SYNC": "truuu",
			},
			err: "invalid syntax",
		},
		{
			name: "invalid writeAcceptPartial env",
			vars: map[string]string{
				"INFLUX_HOST":                 "http://host:8086",
				"INFLUX_TOKEN":                "abc",
				"INFLUX_WRITE_ACCEPT_PARTIAL": "truuu",
			},
			err: "invalid syntax",
		},
		{
			name: "invalid writeUseV2Api env",
			vars: map[string]string{
				"INFLUX_HOST":             "http://host:8086",
				"INFLUX_TOKEN":            "abc",
				"INFLUX_WRITE_USE_V2_API": "truuu",
			},
			err: "invalid syntax",
		},
		{
			name: "with WriteTimeout env",
			vars: map[string]string{
				"INFLUX_HOST":          "http://host:8086",
				"INFLUX_TOKEN":         "abc",
				"INFLUX_DATABASE":      "my-db",
				"INFLUX_ORG":           "my-org",
				"INFLUX_WRITE_TIMEOUT": "10s",
			},
			cfg: &ClientConfig{
				Host:         "http://host:8086",
				Token:        "abc",
				Database:     "my-db",
				Organization: "my-org",
				WriteTimeout: 10 * time.Second,
				WriteOptions: &DefaultWriteOptions,
			},
		},
		{
			name: "with WriteTimeout env invalid",
			vars: map[string]string{
				"INFLUX_HOST":          "http://host:8086",
				"INFLUX_TOKEN":         "abc",
				"INFLUX_DATABASE":      "my-db",
				"INFLUX_ORG":           "my-org",
				"INFLUX_WRITE_TIMEOUT": "one minute",
			},
			err: "time: invalid duration \"one minute\"",
		},
		{
			name: "with QueryTimeout env",
			vars: map[string]string{
				"INFLUX_HOST":          "http://host:8086",
				"INFLUX_TOKEN":         "abc",
				"INFLUX_DATABASE":      "my-db",
				"INFLUX_ORG":           "my-org",
				"INFLUX_QUERY_TIMEOUT": "30s",
			},
			cfg: &ClientConfig{
				Host:         "http://host:8086",
				Token:        "abc",
				Database:     "my-db",
				Organization: "my-org",
				QueryTimeout: 30 * time.Second,
				WriteOptions: &DefaultWriteOptions,
			},
		},
		{
			name: "with QueryTimeout env invalid",
			vars: map[string]string{
				"INFLUX_HOST":          "http://host:8086",
				"INFLUX_TOKEN":         "abc",
				"INFLUX_DATABASE":      "my-db",
				"INFLUX_ORG":           "my-org",
				"INFLUX_QUERY_TIMEOUT": "half minute",
			},
			err: "time: invalid duration \"half minute\"",
		},
	}
	clearEnv := func() {
		os.Unsetenv(envInfluxHost)
		os.Unsetenv(envInfluxToken)
		os.Unsetenv(envInfluxAuthScheme)
		os.Unsetenv(envInfluxOrg)
		os.Unsetenv(envInfluxDatabase)
		os.Unsetenv(envInfluxPrecision)
		os.Unsetenv(envInfluxGzipThreshold)
		os.Unsetenv(envInfluxWriteNoSync)
		os.Unsetenv(envInfluxWriteAcceptPartial)
		os.Unsetenv(envInfluxWriteUseV2Api)
		os.Unsetenv(envInfluxWriteTimeout)
		os.Unsetenv(envInfluxQueryTimeout)
	}
	setEnv := func(vars map[string]string) {
		for k, v := range vars {
			t.Setenv(k, v)
		}
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv()
			setEnv(tc.vars)
			c, err := NewFromEnv()
			if tc.err != "" {
				assert.Error(t, err)
				assert.ErrorContains(t, err, tc.err)
			} else {
				require.NoError(t, err)
				assert.NotNil(t, c)
				assert.Equal(t, tc.cfg.Host, c.config.Host)
				assert.Equal(t, tc.cfg.Token, c.config.Token)
				assert.Equal(t, tc.cfg.AuthScheme, c.config.AuthScheme)
				assert.Equal(t, tc.cfg.Organization, c.config.Organization)
				assert.Equal(t, tc.cfg.Database, c.config.Database)
				assert.Equal(t, tc.cfg.WriteOptions, c.config.WriteOptions)
				assert.Equal(t, tc.cfg.WriteTimeout, c.config.WriteTimeout)
				assert.Equal(t, tc.cfg.QueryTimeout, c.config.QueryTimeout)
			}
		})
	}
}

func TestMakeAPICall(t *testing.T) {
	html := `<html><body><h1>Response</h1></body></html>`
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Content-Type", "text/html")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(html))
	}))
	defer ts.Close()
	client, err := New(ClientConfig{Host: ts.URL, Token: "my-token"})
	require.NoError(t, err)
	turl, err := url.Parse(ts.URL)
	require.NoError(t, err)
	res, err := client.makeAPICall(context.Background(), httpParams{
		endpointURL: turl,
		queryParams: nil,
		httpMethod:  "GET",
		headers:     nil,
		body:        nil,
	})
	assert.NotNil(t, res)
	assert.NoError(t, err)
	assert.Equal(t, "Token my-token", res.Request.Header.Get("Authorization"))
	assert.NoError(t, err)
	_ = res.Body.Close()

	res, err = client.makeAPICall(context.Background(), httpParams{
		endpointURL: turl,
		queryParams: nil,
		httpMethod:  "GET",
		headers:     http.Header{"Authorization": {"Bearer management-api-token"}},
		body:        nil,
	})
	assert.Equal(t, "Bearer management-api-token", res.Request.Header.Get("Authorization"))
	assert.NoError(t, err)
	_ = res.Body.Close()

	client, err = New(ClientConfig{Host: ts.URL, Token: "my-token", AuthScheme: "Bearer"})
	require.NoError(t, err)
	res, err = client.makeAPICall(context.Background(), httpParams{
		endpointURL: turl,
		httpMethod:  "GET",
	})
	assert.Equal(t, "Bearer my-token", res.Request.Header.Get("Authorization"))
	assert.NoError(t, err)
	_ = res.Body.Close()
}

func TestResolveError(t *testing.T) {
	testCases := []struct {
		name               string
		statusCode         int
		contentType        string
		headers            map[string]string
		responseBody       string
		expectedErrMessage string
	}{
		{
			name:               "V2 JSON message response",
			statusCode:         http.StatusBadRequest,
			contentType:        "application/json",
			responseBody:       `{"code":"invalid","message":"compilation failed: error at @1:170-1:171: invalid expression @1:167-1:168: |"}`,
			expectedErrMessage: "invalid: compilation failed: error at @1:170-1:171: invalid expression @1:167-1:168: |",
		},
		{
			name:               "HTML response",
			statusCode:         http.StatusNotFound,
			contentType:        "text/html",
			responseBody:       `<html><body><h1>Not found</h1></body></html>`,
			expectedErrMessage: `<html><body><h1>Not found</h1></body></html>`,
		},
		{
			name:               "Retry-After header",
			statusCode:         492,
			contentType:        "text/html",
			headers:            map[string]string{"Retry-After": "256"},
			responseBody:       `<html><body><h1>Too many requests</h1></body></html>`,
			expectedErrMessage: `<html><body><h1>Too many requests</h1></body></html>`,
		},
		{
			name:               "Invalid JSON response",
			statusCode:         http.StatusBadRequest,
			contentType:        "application/json",
			responseBody:       `{"error": "compilation failed: error at @1:170-1:171: invalid expression @1:167-1:168: |"`,
			expectedErrMessage: `{"error": "compilation failed: error at @1:170-1:171: invalid expression @1:167-1:168: |"`,
		},
		{
			name:               "V3 write error field",
			statusCode:         http.StatusBadRequest,
			contentType:        "application/json",
			responseBody:       `{"error": "compilation failed: error at @1:170-1:171: invalid expression @1:167-1:168: |"}`,
			expectedErrMessage: "compilation failed: error at @1:170-1:171: invalid expression @1:167-1:168: |",
		},
		{
			name:       "JSON response retains array data without content type",
			statusCode: http.StatusBadRequest,
			responseBody: `{"error":"partial write of line protocol occurred","data":[{"error_message":"A generic parsing error occurred: TakeWhile1",
"line_number":2,"original_line":"temperatureroom=room"},
{"error_message":"invalid column type for column 'value', expected iox::column_type::field::float, got iox::column_type::field::integer",
"line_number":4,"original_line":"temperature,room=roo"}]}`,
			expectedErrMessage: "partial write of line protocol occurred",
		},
		{
			name:        "JSON response retains object data",
			statusCode:  http.StatusBadRequest,
			contentType: "application/json",
			responseBody: `{"error":"partial write of line protocol occurred","data":{"error_message":"` +
				`invalid column type for column 'temp', expected iox::column_type::field::float, got ` +
				`iox::column_type::field::string",` +
				`"line_number":2,"original_line":"home,room=Sunroom temp=hi 1735549200"}}`,
			expectedErrMessage: "partial write of line protocol occurred",
		},
		{
			name:               "No error message",
			statusCode:         http.StatusInternalServerError,
			expectedErrMessage: `500 Internal Server Error`,
		},
		{
			name:               "Plain text response",
			responseBody:       `error in InfluxQL statement: parsing error: invalid InfluxQL statement at pos 0. Parsing Error: Nom("databases", Fail)`,
			statusCode:         http.StatusInternalServerError,
			expectedErrMessage: `error in InfluxQL statement: parsing error: invalid InfluxQL statement at pos 0. Parsing Error: Nom("databases", Fail)`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for k, v := range tc.headers {
					w.Header().Add(k, v)
				}
				if tc.contentType != "" {
					w.Header().Set("Content-Type", tc.contentType)
				} else if tc.responseBody != "" {
					// Prevent server from auto-setting Content-Type to text/plain
					w.Header()["Content-Type"] = nil
				}
				w.WriteHeader(tc.statusCode)
				if tc.responseBody != "" {
					_, _ = w.Write([]byte(tc.responseBody))
				}
			}))
			defer ts.Close()

			client, err := New(ClientConfig{Host: ts.URL, Token: "my-token"})
			require.NoError(t, err)

			turl, err := url.Parse(ts.URL)
			require.NoError(t, err)
			turl.Path = "/api/v3/write_lp"

			res, err := client.makeAPICall(context.Background(), httpParams{ //nolint:bodyclose
				endpointURL: turl,
				queryParams: nil,
				httpMethod:  "GET",
				headers:     nil,
				body:        nil,
			})

			assert.Nil(t, res)
			require.Error(t, err)
			assert.Equal(t, tc.expectedErrMessage, err.Error())

			var partialWriteErr *PartialWriteError
			assert.False(t, errors.As(err, &partialWriteErr))

			var serverErr *ServerError
			require.ErrorAs(t, err, &serverErr)
			assert.Equal(t, tc.statusCode, serverErr.StatusCode)
		})
	}

}

func TestWriteErrorClassification(t *testing.T) {
	const points = `home,room=Sunroom temp=96 1735545600
home,room=Sunroom temp="hi" 1735545610
home,room=Sunroom temp=88i 1735545620`
	const rejectedLine = `home,room=Sunroom temp="hi" 1735545610`
	const rejectedLineJSON = `home,room=Sunroom temp=\"hi\" 1735545610`
	const lineError = "invalid column type for column 'temp', expected " +
		"iox::column_type::field::float, got iox::column_type::field::string"

	testCases := []struct {
		name          string
		statusCode    int
		contentType   string
		responseBody  string
		useV2API      bool
		acceptPartial bool
		expectedMsg   string
		expectPartial bool
		expectedLines []PartialWriteLineError
	}{
		{
			name:        "V3 accept partial with renamed error and non-empty array",
			statusCode:  http.StatusBadRequest,
			contentType: "application/json",
			responseBody: `{"error":"write completed with rejected rows","data":[{"error_message":"` +
				lineError + `","line_number":2,"original_line":"` + rejectedLineJSON + `"}]}`,
			acceptPartial: true,
			expectedMsg:   "write completed with rejected rows:\n\tline 2: " + lineError + " (" + rejectedLine + ")",
			expectPartial: true,
			expectedLines: []PartialWriteLineError{{
				ErrorMessage: lineError,
				LineNumber:   2,
				OriginalLine: rejectedLine,
			}},
		},
		{
			name:       "V3 accept partial without content type",
			statusCode: http.StatusBadRequest,
			responseBody: `{"error":"write completed with rejected rows","data":[{"error_message":"` +
				lineError + `","line_number":2,"original_line":"` + rejectedLineJSON + `"}]}`,
			acceptPartial: true,
			expectedMsg:   "write completed with rejected rows:\n\tline 2: " + lineError + " (" + rejectedLine + ")",
			expectPartial: true,
			expectedLines: []PartialWriteLineError{{
				ErrorMessage: lineError,
				LineNumber:   2,
				OriginalLine: rejectedLine,
			}},
		},
		{
			name:        "V3 accept partial with malformed non-empty array",
			statusCode:  http.StatusBadRequest,
			contentType: "application/json",
			responseBody: `{"error":"write completed with rejected rows","data":[{"line_number":"invalid",` +
				`"original_line":"` + rejectedLineJSON + `"}]}`,
			acceptPartial: true,
			expectedMsg: "write completed with rejected rows:\n\t" +
				`{"line_number":"invalid","original_line":"` + rejectedLineJSON + `"}`,
			expectPartial: true,
		},
		{
			name:        "V3 accept partial with mixed primitive and typed entries",
			statusCode:  http.StatusBadRequest,
			contentType: "application/json",
			responseBody: `{"error":"write completed with rejected rows","data":[1,{"error_message":"` +
				lineError + `","line_number":2,"original_line":"` + rejectedLineJSON + `"}]}`,
			acceptPartial: true,
			expectedMsg: "write completed with rejected rows:\n\t1\n\t" +
				`{"error_message":"` + lineError + `","line_number":2,"original_line":"` +
				rejectedLineJSON + `"}`,
			expectPartial: true,
			expectedLines: []PartialWriteLineError{{
				ErrorMessage: lineError,
				LineNumber:   2,
				OriginalLine: rejectedLine,
			}},
		},
		{
			name:          "V3 accept partial with string entries",
			statusCode:    http.StatusBadRequest,
			contentType:   "application/json",
			responseBody:  `{"error":"write completed with rejected rows","data":["` + rejectedLineJSON + `"]}`,
			acceptPartial: true,
			expectedMsg:   "write completed with rejected rows:\n\t\"" + rejectedLineJSON + "\"",
			expectPartial: true,
		},
		{
			name:          "V3 accept partial with error message only",
			statusCode:    http.StatusBadRequest,
			contentType:   "application/json",
			responseBody:  `{"error":"write completed with rejected rows","data":[{"error_message":"` + lineError + `"}]}`,
			acceptPartial: true,
			expectedMsg:   "write completed with rejected rows:\n\t" + lineError,
			expectPartial: true,
			expectedLines: []PartialWriteLineError{{
				ErrorMessage: lineError,
			}},
		},
		{
			name:          "V3 accept partial with line number but no original line",
			statusCode:    http.StatusBadRequest,
			contentType:   "application/json",
			responseBody:  `{"error":"write completed with rejected rows","data":[{"error_message":"` + lineError + `","line_number":2}]}`,
			acceptPartial: true,
			expectedMsg:   "write completed with rejected rows:\n\tline 2: " + lineError,
			expectPartial: true,
			expectedLines: []PartialWriteLineError{{
				ErrorMessage: lineError,
				LineNumber:   2,
			}},
		},
		{
			name:        "V3 accept partial with entry missing error message",
			statusCode:  http.StatusBadRequest,
			contentType: "application/json",
			responseBody: `{"error":"write completed with rejected rows","data":[{"line_number":2,"original_line":"` +
				rejectedLineJSON + `"}]}`,
			acceptPartial: true,
			expectedMsg: "write completed with rejected rows:\n\t" +
				`{"line_number":2,"original_line":"` + rejectedLineJSON + `"}`,
			expectPartial: true,
		},
		{
			name:          "V3 accept partial with empty array",
			statusCode:    http.StatusBadRequest,
			contentType:   "application/json",
			responseBody:  `{"error":"write failed","data":[]}`,
			acceptPartial: true,
			expectedMsg:   "write failed",
		},
		{
			name:        "V3 accept partial with object details remains generic",
			statusCode:  http.StatusBadRequest,
			contentType: "application/json",
			responseBody: `{"error":"line protocol parsing error","data":{"error_message":"` +
				lineError + `","line_number":2,"original_line":"` + rejectedLineJSON + `"}}`,
			acceptPartial: true,
			expectedMsg:   "line protocol parsing error:\n\tline 2: " + lineError + " (" + rejectedLine + ")",
		},
		{
			name:        "V3 reject partial with object details",
			statusCode:  http.StatusBadRequest,
			contentType: "application/json",
			responseBody: `{"error":"line protocol parsing error","data":{"error_message":"` +
				lineError + `","line_number":2,"original_line":"` + rejectedLineJSON + `"}}`,
			acceptPartial: false,
			expectedMsg:   "line protocol parsing error:\n\tline 2: " + lineError + " (" + rejectedLine + ")",
		},
		{
			name:        "V3 reject write with object details invalid line_number",
			statusCode:  http.StatusBadRequest,
			contentType: "application/json",
			responseBody: `{"error":"line protocol parsing error","data":{"error_message":"` +
				"bad line" + `","line_number":"aa","original_line":"` + rejectedLineJSON + `"}}`,
			acceptPartial: false,
			expectedMsg:   "line protocol parsing error:\n\tbad line",
		},
		{
			name:        "V2 never returns partial write error",
			statusCode:  http.StatusBadRequest,
			contentType: "application/json",
			responseBody: `{"error":"partial write of line protocol occurred","data":[{"error_message":"` +
				lineError + `","line_number":2,"original_line":"` + rejectedLineJSON + `"}]}`,
			useV2API:      true,
			acceptPartial: true,
			expectedMsg:   "partial write of line protocol occurred",
		},
		{
			name:        "V3 non-400 never returns partial write error",
			statusCode:  http.StatusInternalServerError,
			contentType: "application/json",
			responseBody: `{"error":"partial write of line protocol occurred","data":[{"error_message":"` +
				lineError + `","line_number":2,"original_line":"` + rejectedLineJSON + `"}]}`,
			acceptPartial: true,
			expectedMsg:   "partial write of line protocol occurred",
		},
		{
			name:          "V3 scalar data remains generic",
			statusCode:    http.StatusBadRequest,
			contentType:   "application/json",
			responseBody:  `{"error":"write failed","data":"invalid"}`,
			acceptPartial: true,
			expectedMsg:   "write failed",
		},
		{
			name:          "V3 empty object data remains generic",
			statusCode:    http.StatusBadRequest,
			contentType:   "application/json",
			responseBody:  `{"error":"write failed","data":{}}`,
			acceptPartial: true,
			expectedMsg:   "write failed",
		},
		{
			name:          "V3 null data remains generic",
			statusCode:    http.StatusBadRequest,
			contentType:   "application/json",
			responseBody:  `{"error":"write failed","data":null}`,
			acceptPartial: true,
			expectedMsg:   "write failed",
		},
		{
			name:          "V3 malformed JSON preserves raw response",
			statusCode:    http.StatusBadRequest,
			contentType:   "application/json",
			responseBody:  `{"error":"write failed"`,
			acceptPartial: true,
			expectedMsg:   `{"error":"write failed"`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(tc.responseBody))
			}))
			defer server.Close()

			client, err := New(ClientConfig{
				Host:     server.URL,
				Token:    "token",
				Database: "database",
			})
			require.NoError(t, err)

			err = client.Write(
				context.Background(),
				[]byte(points),
				WithUseV2Api(tc.useV2API),
				WithAcceptPartial(tc.acceptPartial),
			)
			require.Error(t, err)
			assert.Equal(t, tc.expectedMsg, err.Error())

			var partialErr *PartialWriteError
			if tc.expectPartial {
				require.ErrorAs(t, err, &partialErr)
				assert.Equal(t, tc.expectedLines, partialErr.LineErrors)
			} else {
				assert.False(t, errors.As(err, &partialErr))
			}

			var serverErr *ServerError
			require.ErrorAs(t, err, &serverErr)
			assert.Equal(t, tc.statusCode, serverErr.StatusCode)
		})
	}
}

func TestResolveErrorBodyReadError(t *testing.T) {
	testCases := []struct {
		name        string
		contentType string
	}{
		{name: "text/plain", contentType: "text/plain"},
		{name: "application/json", contentType: "application/json"},
	}

	for _, tc := range testCases {
		errResponse := &http.Response{
			StatusCode: http.StatusBadRequest,
			Status:     "400 Bad Request",
			Header:     http.Header{"Content-Type": []string{tc.contentType}},
			Body:       io.NopCloser(iotest.ErrReader(errors.New("simulated read error"))),
		}

		err := (&Client{}).resolveHTTPError(errResponse)
		require.Error(t, err, tc.name)
		assert.Equal(t, "cannot read error response: simulated read error", err.Error(), tc.name)
	}
}

func TestNewServerError(t *testing.T) {
	message := "message"
	err := NewServerError(message)
	assert.Equal(t, err.Message, message)
}

func TestPartialWriteErrorUnwrapNil(t *testing.T) {
	var err *PartialWriteError
	assert.Nil(t, err.Unwrap())
}

func TestFixUrl(t *testing.T) {
	testCases := []*struct {
		input        string
		expected     string
		expectedSafe bool
	}{
		{
			input:        "https://192.168.0.1:85",
			expected:     "192.168.0.1:85",
			expectedSafe: true,
		},
		{
			input:        "http://192.168.0.1:85",
			expected:     "192.168.0.1:85",
			expectedSafe: false,
		},
		{
			input:        "https://192.168.0.1",
			expected:     "192.168.0.1:443",
			expectedSafe: true,
		},
		{
			input:        "http://192.168.0.1",
			expected:     "192.168.0.1:80",
			expectedSafe: false,
		},
		{
			input:        "https://192.168.0.5/db",
			expected:     "192.168.0.5:443/db",
			expectedSafe: true,
		},
		{
			input:        "http://192.168.0.5/db",
			expected:     "192.168.0.5:80/db",
			expectedSafe: false,
		},
		{
			input:        "http://192.168.0.5:8080/db",
			expected:     "192.168.0.5:8080/db",
			expectedSafe: false,
		},
		{
			input:        "http://[2001:db8::1]",
			expected:     "[2001:db8::1]:80",
			expectedSafe: false,
		},
		{
			input:        "https://[2001:db8:a0b:12f0::1%25eth0]:15000",
			expected:     "[2001:db8:a0b:12f0::1%25eth0]:15000",
			expectedSafe: true,
		},
		{
			input:        "http://[2001:db8::1]:8080/",
			expected:     "[2001:db8::1]:8080/",
			expectedSafe: false,
		},
		{
			input:        "https://[fe80::1%25eth%250]:15000",
			expected:     "[fe80::1%25eth%250]:15000",
			expectedSafe: true,
		},
		{
			input:        "https://[fe80::1%25eth%200]:15000",
			expected:     "[fe80::1%25eth%200]:15000",
			expectedSafe: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.input,
			func(t *testing.T) {
				u, safe := ReplaceURLProtocolWithPort(tc.input)
				assert.Equal(t, tc.expected, u)
				assert.Equal(t, tc.expectedSafe, safe)
			})
	}
}

func TestFixUrlInvalidURL(t *testing.T) {
	for _, input := range []string{"http://2001:db8::1:8080/", "http://host:invalid"} {
		t.Run(input, func(t *testing.T) {
			endpoint, safe := ReplaceURLProtocolWithPort(input)
			assert.Empty(t, endpoint)
			assert.False(t, safe)
		})
	}
}

func TestGetVersionInHeaderSuccess(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("X-Influxdb-Version", "3.0.0")
		w.Write([]byte(
			`{"version": "2.0"}`,
		))
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()
	client, err := New(ClientConfig{Host: ts.URL, Token: "my-token"})
	require.NoError(t, err)
	version, err := client.GetServerVersion()
	require.NoError(t, err)
	assert.Equal(t, "3.0.0", version)
}

func TestGetVersionInBodySuccess(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(
			`{"version": "2.0"}`,
		))
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()
	client, err := New(ClientConfig{Host: ts.URL, Token: "my-token"})
	require.NoError(t, err)
	version, err := client.GetServerVersion()
	require.NoError(t, err)
	assert.Equal(t, "2.0", version)
}

func TestGetVersionInvalid(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Something", "3.0.0")
		w.Write([]byte(
			`{"something": "2.0"}`,
		))
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()
	client, err := New(ClientConfig{Host: ts.URL, Token: "my-token"})
	require.NoError(t, err)
	version, err := client.GetServerVersion()
	require.NoError(t, err)
	assert.Empty(t, version)
}

func TestGetVersionFail(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("X-Influxdb-Version", "3.0.0")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()
	client, err := New(ClientConfig{Host: ts.URL, Token: "my-token"})
	require.NoError(t, err)
	version, err := client.GetServerVersion()
	assert.Equal(t, "500 Internal Server Error", err.Error())
	assert.Empty(t, version)
}

func TestGetVersionMalformJson(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(
			`{Invalid`,
		))
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()
	client, err := New(ClientConfig{Host: ts.URL, Token: "my-token"})
	require.NoError(t, err)
	version, err := client.GetServerVersion()
	assert.Contains(t, err.Error(), "invalid character")
	assert.Empty(t, version)
}

const (
	influxdbServerCertFile = "testdata/certificates/influxdb.crt"
	influxdbKeyFile        = "testdata/certificates/influxdb.key"
	influxdbP12            = "testdata/certificates/influxdb.p12"

	otherServerCertFile = "testdata/certificates/other-server.crt"
	otherKeyFile        = "testdata/certificates/other-server.key"
	otherCertP12        = "testdata/certificates/other-server.p12"

	clientCertFile = "testdata/certificates/client.crt"
	clientKeyFile  = "testdata/certificates/client.key"
	clientCertP12  = "testdata/certificates/client.p12"

	password = "changeit"
)

func createSecureWriteServer(t *testing.T, clientCertFile string) *httptest.Server {
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "{}")
	}))

	tlsConfig, err := createServerTlsConfig(influxdbServerCertFile, influxdbKeyFile, clientCertFile)
	if err != nil {
		t.Fatalf("failed to create server TLS config: %v", err)
	}
	ts.TLS = tlsConfig
	ts.StartTLS()
	return ts
}

type TlsTestCase struct {
	name              string
	serverCertPath    string
	clientCertPath    string
	clientCertKeyPath string
	password          string
	assertErr         func(t *testing.T, clientErr, writeErr error)
}

func TestWriteSecureServer(t *testing.T) {
	// Certificates required for these TLS/mTLS tests are generated automatically by TestMain.
	testCases := []TlsTestCase{
		{
			name:           "tls success with valid server certificate",
			serverCertPath: influxdbServerCertFile,
		},
		{
			name:           "tls fail with wrong server certificate",
			serverCertPath: otherServerCertFile,
			assertErr: func(t *testing.T, clientErr, writeErr error) {
				require.NoError(t, clientErr)
				var certErr *tls.CertificateVerificationError
				require.ErrorAs(t, writeErr, &certErr)
			},
		},
		{
			name:              "mtls success with valid client and server certificates",
			serverCertPath:    influxdbServerCertFile,
			clientCertPath:    clientCertFile,
			clientCertKeyPath: clientKeyFile,
		},
		{
			name:           "mtls success with valid client p12 file",
			serverCertPath: influxdbServerCertFile,
			clientCertPath: clientCertP12,
			password:       password,
		},
		{
			name:           "mtls fail with wrong password client p12 file",
			serverCertPath: influxdbServerCertFile,
			clientCertPath: clientCertP12,
			password:       "wrongpass",
			assertErr: func(t *testing.T, clientErr, writeErr error) {
				require.Error(t, clientErr)
				assert.Contains(t, clientErr.Error(), "loading client certificate: pkcs12: decryption password incorrect")
			},
		},
		{
			name:              "mtls fail with wrong client certificates",
			serverCertPath:    influxdbServerCertFile,
			clientCertPath:    otherServerCertFile,
			clientCertKeyPath: otherKeyFile,
			assertErr: func(t *testing.T, clientErr, writeErr error) {
				require.NoError(t, clientErr)
				require.Error(t, writeErr)
				assert.Contains(t, writeErr.Error(), "certificate required")
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			clientCert := ""
			// tc.clientCertPath != "" means this is a mTLS test
			if tc.clientCertPath != "" {
				clientCert = clientCertFile
			}
			ts := createSecureWriteServer(t, clientCert)
			defer ts.Close()

			client, clientErr := createClient(t, ts.URL, tc.serverCertPath, tc.clientCertPath, tc.clientCertKeyPath, tc.password)
			var writeErr error
			if client != nil {
				writeErr = client.Write(context.Background(), []byte("test,type=negative val=1"))
			}

			if tc.assertErr != nil {
				tc.assertErr(t, clientErr, writeErr)
			} else {
				require.NoError(t, clientErr)
				require.NoError(t, writeErr)
			}
		})
	}
}

func TestQuerySecureServer(t *testing.T) {
	// Certificates required for these TLS/mTLS tests are generated automatically by TestMain.
	testCases := []TlsTestCase{
		{
			name:           "tls success with valid server certificate",
			serverCertPath: influxdbServerCertFile,
		},
		{
			name:           "tls fail with wrong server certificate",
			serverCertPath: otherServerCertFile,
			assertErr: func(t *testing.T, clientErr, queryError error) {
				require.NoError(t, clientErr)
				assert.Contains(t, queryError.Error(), "tls: failed to verify certificate")
			},
		},
		{
			name:              "mtls success with valid client and server certificates",
			serverCertPath:    influxdbServerCertFile,
			clientCertPath:    clientCertFile,
			clientCertKeyPath: clientKeyFile,
		},
		{
			name:           "mtls success with valid client p12 file",
			serverCertPath: influxdbServerCertFile,
			clientCertPath: clientCertP12,
			password:       password,
		},
		{
			name:           "mtls fail with wrong password client p12 file",
			serverCertPath: influxdbServerCertFile,
			clientCertPath: clientCertP12,
			password:       "wrongpass",
			assertErr: func(t *testing.T, clientErr, queryError error) {
				require.Error(t, clientErr)
				assert.Contains(t, clientErr.Error(), "loading client certificate: pkcs12: decryption password incorrect")
			},
		},
		{
			name:              "mtls fail with wrong client certificates",
			serverCertPath:    influxdbServerCertFile,
			clientCertPath:    otherServerCertFile,
			clientCertKeyPath: otherKeyFile,
			assertErr: func(t *testing.T, clientErr, queryError error) {
				require.NoError(t, clientErr)
				require.Error(t, queryError)
				assert.Regexp(t, `(tls: certificate required|rpc error)`, queryError.Error())

			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			clientCert := ""
			// tc.clientCertPath != "" means this is a mTLS test
			if tc.clientCertPath != "" {
				clientCert = clientCertFile
			}

			tlsConfig, err := createServerTlsConfig(influxdbServerCertFile, influxdbKeyFile, clientCert)
			require.NoError(t, err)

			server := *testutil.StartMockFlightServer(t, 0, tlsConfig)
			defer func() {
				server.Shutdown()
			}()
			u := "https://" + server.Addr().String()
			client, clientErr := createClient(t, u, tc.serverCertPath, tc.clientCertPath, tc.clientCertKeyPath, tc.password)
			defer func() {
				if client != nil {
					client.Close()
				}
			}()
			var queryErr error
			if client != nil {
				_, queryErr = client.Query(context.Background(), "select * from test")
			}
			if tc.assertErr != nil {
				tc.assertErr(t, clientErr, queryErr)
			} else {
				require.NoError(t, clientErr)
				require.NoError(t, queryErr)
			}
		})
	}
}

func createServerTlsConfig(serverCertPath string, serverKeyPath string, clientCertPath string) (*tls.Config, error) {
	certificate, err := loadCertificate(serverCertPath, serverKeyPath, "")
	if err != nil {
		return nil, err
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{certificate},
	}

	if clientCertPath != "" {
		clientCertPool, err := loadX509CertPool(clientCertFile)
		if err != nil {
			return nil, err
		}
		tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
		tlsConfig.ClientCAs = clientCertPool
	}

	return tlsConfig, nil
}

func createClient(
	t *testing.T, url string,
	serverCert string,
	clientCert string,
	clientKey string,
	clientPassword string) (*Client, error) {
	client, err := New(ClientConfig{
		Host:                  url,
		Token:                 "my-token",
		Database:              "my-database",
		SSLRootsFilePath:      serverCert,
		ClientCertificatePath: clientCert,
		ClientKeyPath:         clientKey,
		ClientKeyFilePassword: clientPassword,
	})
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() {
		client.Close()
	})

	return client, nil
}
