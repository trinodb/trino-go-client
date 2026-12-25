package trino

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFormatDSN(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		config *Config
		want   string
	}{
		{
			name: "session properties",
			config: &Config{
				ServerURI:         "http://foobar@localhost:8080",
				SessionProperties: map[string]string{"query_priority": "1"},
			},
			want: "http://foobar@localhost:8080?session_properties=query_priority%3A1&source=trino-go-client",
		},
		{
			name: "resource estimates",
			config: &Config{
				ServerURI:         "http://foobar@localhost:8080",
				ResourceEstimates: map[string]string{"PEAK_MEMORY": "1GB", "EXECUTION_TIME": "1.5h"},
			},
			want: "http://foobar@localhost:8080?resourceEstimates=EXECUTION_TIME%3A1.5h%3BPEAK_MEMORY%3A1GB&source=trino-go-client",
		},
		{
			name: "trace token, client info and language",
			config: &Config{
				ServerURI:  "http://foobar@localhost:8080",
				TraceToken: "trace-123",
				ClientInfo: "batch job #7",
				Language:   "en-US",
			},
			want: "http://foobar@localhost:8080?client_info=batch+job+%237&language=en-US&source=trino-go-client&trace_token=trace-123",
		},
		{
			name: "time zone",
			config: &Config{
				ServerURI: "http://foobar@localhost:8080",
				TimeZone:  "Asia/Tokyo",
			},
			want: "http://foobar@localhost:8080?source=trino-go-client&timezone=Asia%2FTokyo",
		},
		{
			name: "naive time zone",
			config: &Config{
				ServerURI:     "http://foobar@localhost:8080",
				TimeZone:      "America/New_York",
				NaiveTimeZone: "UTC",
			},
			want: "http://foobar@localhost:8080?naiveTimeZone=UTC&source=trino-go-client&timezone=America%2FNew_York",
		},
		{
			name: "explicit prepare disabled",
			config: &Config{
				ServerURI:              "https://foobar@localhost:8090",
				DisableExplicitPrepare: true,
			},
			want: "https://foobar@localhost:8090?explicitPrepare=false&source=trino-go-client",
		},
		{
			name: "credentials check disabled",
			config: &Config{
				ServerURI:                "https://foobar@localhost:8090",
				SkipConnectionValidation: true,
			},
			want: "https://foobar@localhost:8090?source=trino-go-client&validateConnection=false",
		},
		{
			name: "multiple client tags",
			config: &Config{
				ServerURI:         "http://foobar@localhost:8080",
				SessionProperties: map[string]string{"query_priority": "1"},
				ClientTags:        []string{"test1", "test2", "test3"},
			},
			want: "http://foobar@localhost:8080?clientTags=test1%2Ctest2%2Ctest3&session_properties=query_priority%3A1&source=trino-go-client",
		},
		{
			name: "single client tag",
			config: &Config{
				ServerURI:         "http://foobar@localhost:8080",
				SessionProperties: map[string]string{"query_priority": "1"},
				ClientTags:        []string{"test1"},
			},
			want: "http://foobar@localhost:8080?clientTags=test1&session_properties=query_priority%3A1&source=trino-go-client",
		},
		{
			name: "client tags with special characters",
			config: &Config{
				ServerURI:         "http://foobar@localhost:8080",
				SessionProperties: map[string]string{"query_priority": "1"},
				ClientTags:        []string{"foo %20", "bar=test", "baz#tag"},
			},
			want: "http://foobar@localhost:8080?clientTags=foo+%2520%2Cbar%3Dtest%2Cbaz%23tag&session_properties=query_priority%3A1&source=trino-go-client",
		},
		{
			name: "SSL cert path",
			config: &Config{
				ServerURI:         "https://foobar@localhost:8080",
				SessionProperties: map[string]string{"query_priority": "1"},
				SSLCertPath:       "cert.pem",
			},
			want: "https://foobar@localhost:8080?SSLCertPath=cert.pem&session_properties=query_priority%3A1&source=trino-go-client",
		},
		{
			name: "SSL cert",
			config: &Config{
				ServerURI:         "https://foobar@localhost:8080",
				SessionProperties: map[string]string{"query_priority": "1"},
				SSLCert:           sampleCertificatePEM,
			},
			want: "https://foobar@localhost:8080?SSLCert=" + url.QueryEscape(sampleCertificatePEM) + "&session_properties=query_priority%3A1&source=trino-go-client",
		},
		{
			name: "https without SSL cert",
			config: &Config{
				ServerURI:         "https://foobar@localhost:8080",
				SessionProperties: map[string]string{"query_priority": "1"},
			},
			want: "https://foobar@localhost:8080?session_properties=query_priority%3A1&source=trino-go-client",
		},
		{
			name: "SSL client cert and key path",
			config: &Config{
				ServerURI:         "https://foobar@localhost:8080",
				SSLClientCertPath: "client.pem",
				SSLClientKeyPath:  "client-key.pem",
			},
			want: "https://foobar@localhost:8080?SSLClientCertPath=client.pem&SSLClientKeyPath=client-key.pem&source=trino-go-client",
		},
		{
			name: "SSL client cert and key string",
			config: &Config{
				ServerURI:     "https://foobar@localhost:8080",
				SSLClientCert: sampleCertificatePEM,
				SSLClientKey:  "sample-key",
			},
			want: "https://foobar@localhost:8080?SSLClientCert=" + url.QueryEscape(sampleCertificatePEM) + "&SSLClientKey=sample-key&source=trino-go-client",
		},
		{
			name: "SSL verification mode CA",
			config: &Config{
				ServerURI:       "https://foobar@localhost:8080",
				SSLVerification: SSLVerificationCA,
			},
			want: "https://foobar@localhost:8080?SSLVerification=CA&source=trino-go-client",
		},
		{
			name: "HTTP proxy",
			config: &Config{
				ServerURI: "http://foobar@localhost:8080",
				HTTPProxy: "proxy.example.com:3128",
			},
			want: "http://foobar@localhost:8080?httpProxy=proxy.example.com%3A3128&source=trino-go-client",
		},
		{
			name: "SOCKS proxy",
			config: &Config{
				ServerURI:  "http://foobar@localhost:8080",
				SOCKSProxy: "[::1]:1080",
			},
			want: "http://foobar@localhost:8080?socksProxy=%5B%3A%3A1%5D%3A1080&source=trino-go-client",
		},
		{
			name: "extra credentials",
			config: &Config{
				ServerURI:        "http://foobar@localhost:8080",
				ExtraCredentials: map[string]string{"token": "mYtOkEn", "otherToken": "oThErToKeN%*!#@special"},
			},
			want: "http://foobar@localhost:8080?extra_credentials=otherToken%3AoThErToKeN%25%2A%21%23%40special%3Btoken%3AmYtOkEn&source=trino-go-client",
		},
		{
			name: "kerberos",
			config: &Config{
				ServerURI:                 "https://foobar@localhost:8090",
				SessionProperties:         map[string]string{"query_priority": "1"},
				KerberosEnabled:           true,
				KerberosKeytabPath:        "/opt/test.keytab",
				KerberosPrincipal:         "trino/testhost",
				KerberosRealm:             "example.com",
				KerberosConfigPath:        "/etc/krb5.conf",
				KerberosRemoteServiceName: "service",
				SSLCertPath:               "/tmp/test.cert",
			},
			want: "https://foobar@localhost:8090?KerberosConfigPath=%2Fetc%2Fkrb5.conf&KerberosEnabled=true&KerberosKeytabPath=%2Fopt%2Ftest.keytab&KerberosPrincipal=trino%2Ftesthost&KerberosRealm=example.com&KerberosRemoteServiceName=service&SSLCertPath=%2Ftmp%2Ftest.cert&session_properties=query_priority%3A1&source=trino-go-client",
		},
		{
			name: "multiple catalog roles",
			config: &Config{
				ServerURI:         "https://foobar@localhost:8090",
				SessionProperties: map[string]string{"query_priority": "1"},
				Roles:             map[string]string{"catalog1": "role1", "catalog2": "role2"},
			},
			want: "https://foobar@localhost:8090?roles=catalog1%3Arole1%3Bcatalog2%3Arole2&session_properties=query_priority%3A1&source=trino-go-client",
		},
		{
			name: "single catalog role",
			config: &Config{
				ServerURI:         "https://foobar@localhost:8090",
				SessionProperties: map[string]string{"query_priority": "1"},
				Roles:             map[string]string{"catalog1": "role1"},
			},
			want: "https://foobar@localhost:8090?roles=catalog1%3Arole1&session_properties=query_priority%3A1&source=trino-go-client",
		},
		{
			name: "access token",
			config: &Config{
				ServerURI:   "https://foobar@localhost:8090",
				AccessToken: "token",
			},
			want: "https://foobar@localhost:8090?accessToken=token&source=trino-go-client",
		},
		{
			name: "query timeout",
			config: &Config{
				ServerURI:    "https://foobar@localhost:8090",
				QueryTimeout: ptr(10 * time.Second),
			},
			want: "https://foobar@localhost:8090?query_timeout=10s&source=trino-go-client",
		},
		{
			name: "request retry timeout",
			config: &Config{
				ServerURI:           "https://foobar@localhost:8090",
				RequestRetryTimeout: &[]time.Duration{45 * time.Second}[0],
			},
			want: "https://foobar@localhost:8090?request_retry_timeout=45s&source=trino-go-client",
		},
		{
			name: "forward authorization header",
			config: &Config{
				ServerURI:                  "https://foobar@localhost:8090",
				ForwardAuthorizationHeader: true,
			},
			want: "https://foobar@localhost:8090?forwardAuthorizationHeader=true&source=trino-go-client",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.config.FormatDSN()

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestFormatDSNRejects(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		config *Config
	}{
		{
			name:   "malformed URL",
			config: &Config{ServerURI: ":("},
		},
		{
			name: "kerberos without TLS",
			config: &Config{
				ServerURI:       "http://foobar@localhost:8090",
				KerberosEnabled: true,
			},
		},
		{
			name:   "password without TLS",
			config: &Config{ServerURI: "http://user:secret@localhost:8080"},
		},
		{
			name: "client certificate without key",
			config: &Config{
				ServerURI:         "https://foobar@localhost:8090",
				SSLClientCertPath: "client.pem",
			},
		},
		{
			name: "client key without certificate",
			config: &Config{
				ServerURI:        "https://foobar@localhost:8090",
				SSLClientKeyPath: "client-key.pem",
			},
		},
		{
			name: "client certificate without TLS",
			config: &Config{
				ServerURI:         "http://foobar@localhost:8090",
				SSLClientCertPath: "client.pem",
				SSLClientKeyPath:  "client-key.pem",
			},
		},
		{
			name: "client certificate path and string together",
			config: &Config{
				ServerURI:         "https://foobar@localhost:8090",
				SSLClientCertPath: "client.pem",
				SSLClientCert:     sampleCertificatePEM,
				SSLClientKeyPath:  "client-key.pem",
			},
		},
		{
			name: "client key path and string together",
			config: &Config{
				ServerURI:         "https://foobar@localhost:8090",
				SSLClientCertPath: "client.pem",
				SSLClientKeyPath:  "client-key.pem",
				SSLClientKey:      "sample-key",
			},
		},
		{
			name: "unknown SSL verification mode",
			config: &Config{
				ServerURI:       "https://foobar@localhost:8090",
				SSLVerification: "bogus",
			},
		},
		{
			name: "SSL verification without TLS",
			config: &Config{
				ServerURI:       "http://foobar@localhost:8090",
				SSLVerification: SSLVerificationNone,
			},
		},
		{
			name: "HTTP and SOCKS proxy together",
			config: &Config{
				ServerURI:  "http://foobar@localhost:8090",
				HTTPProxy:  "proxy:3128",
				SOCKSProxy: "proxy:1080",
			},
		},
		{
			name: "proxy with a custom client",
			config: &Config{
				ServerURI:        "http://foobar@localhost:8090",
				CustomClientName: "client_name",
				HTTPProxy:        "proxy:3128",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.config.FormatDSN()

			require.Error(t, err)
		})
	}
}

func ptr[T any](v T) *T {
	return &v
}

const sampleCertificatePEM = `-----BEGIN CERTIFICATE-----
MIIFijCCA3ICCQDngXKCZFwSazANBgkqhkiG9w0BAQsFADCBhjELMAkGA1UEBhMC
WFgxEjAQBgNVBAgMCVN0YXRlTmFtZTERMA8GA1UEBwwIQ2l0eU5hbWUxFDASBgNV
BAoMC0NvbXBhbnlOYW1lMRswGQYDVQQLDBJDb21wYW55U2VjdGlvbk5hbWUxHTAb
BgNVBAMMFENvbW1vbk5hbWVPckhvc3RuYW1lMB4XDTIzMDUxNzE2MzQ0MloXDTMz
MDUxNDE2MzQ0MlowgYYxCzAJBgNVBAYTAlhYMRIwEAYDVQQIDAlTdGF0ZU5hbWUx
ETAPBgNVBAcMCENpdHlOYW1lMRQwEgYDVQQKDAtDb21wYW55TmFtZTEbMBkGA1UE
CwwSQ29tcGFueVNlY3Rpb25OYW1lMR0wGwYDVQQDDBRDb21tb25OYW1lT3JIb3N0
bmFtZTCCAiIwDQYJKoZIhvcNAQEBBQADggIPADCCAgoCggIBAKzz/SIuOiHZbUAH
xCWrMaiJybdHHHl0smCu50XKvl/ZkszO1c4aES8/Vohw44ttaE+GOknTSGPka356
NqwdPYMjnXN0d5HY5T5nOfgLxGD/1iCHACrT4gkd1asJ7eFaUgud0a+e9+oG53Vh
Z3QV8+5JaWPuBMudJ8EOtrPMd0dJKVzeExTbpQLJ9HdIsHc6DXqshACd8Iy+ezqf
OoYMYyJMAHO86MZrTs3t9AwUADlvntrwwObVrZ3v43IOKwJTRnpImmVlkouKrGn/
HKzRmJEJ6hJQXhuhqI/0rr61XR8aa8Gs0FqtTTMJ32+PciPPzFtFVLAeA417lYz+
uXZ6IpTLK4oDH8Q6gJY80GYqcGc+01ZY90W2L+odTz9P74vnTvsUgSjOcy7prJ0+
WxoeBNPvkLeetX9WDZW4XaR++HVO1qelNJQqeB6Nver9MJdKkXvR3OxT6iluqXfA
l9JJ57tnzspSrttjWG4kwwiaGn/4xPqd95Hp0r1WAK8U0Cqtvz+Zw9jl341tC1Ya
K1KFIErZYf0KX8ZiYvmkHaTRxYiCmFnnfLtGdrAWkacisLKMhjeb9LXwC/TVtvio
a+ofiW2DX80pQptkfNJs9P19ZFEojPAEFHiZFpz5yZSxHglxIsdIhRsuy5xb/KTo
zey3tsKQJaFIah+aHKjyn3uZx2IRAgMBAAEwDQYJKoZIhvcNAQELBQADggIBAIs5
sbCMB6bT0hcNFqFRCI/BL23m5jwdL9kNWDlEQxBvErtzTC+uStGrCqwV+qu49QAZ
64kUolbzFyq/hQFpHd+9EzNkZGbiOf5toWaBUP6jaZzqYPdfDW+AwIA7iPHcqwH1
iWX2zuAWAICy4H+S4oa/ShOPc8BrrnS8k5f1NpergOhd+wl+szuXJN9Tjli3wd/k
L7f86xvZfOrEbss8YP4QE0+mKh6G71NLEVQ4SV7yIE2hCNLDFWS2ltGVRLv6CDaQ
fXIQrZx2Khvpj+HI/hrwm1wV8Cg5w2IvB831YjTSepSoos0Cc/qYC78zqol/NbwL
7TdHtuZKukDrisRiCDdoKFmS1/IUVeVR2352CG8G3Zo0wwfzoKLxLUtunnrKMmmO
r2jXykqP2hb1dApBNFM7FoaJ7a0j6EcURW8wYl4I+b9ymftPnnZ8mgrjwvLh5ETj
RgGsIBychLZoc1WWTZWu62+mvmSJnzEIFfaiSeYZLaL6qFHm6kqsAUn4s1Looj8/
XoCNjMecchWbpHGCPwMFH1k2smxu7bKk/RJNuWSVn1IPUceJnOBHZGj92aJGZpjr
8j39T3dK9F2r5rHwjZpeEIhyhbLw6pYKif+lBgAWJD3waG0ycwURA02/POHN4CpT
FKu5ZAlRfb2aYegr49DHhzoVAdInWQmP+5EZEUD1
-----END CERTIFICATE-----`

func TestParseDSNToConfig(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		config *Config
	}{
		{
			name: "HTTPS with custom client and full configuration",
			config: &Config{
				ServerURI:                  "https://foobar@localhost:8080",
				Source:                     "trino-go-client",
				Catalog:                    "test_catalog",
				Schema:                     "test_schema",
				SessionProperties:          map[string]string{"session_property_one": "1", "session_property_two": "2"},
				ExtraCredentials:           map[string]string{"extra_credential_one": "1", "extra_credential_two": "2"},
				ClientTags:                 []string{"tag1", "tag2", "tag3"},
				TraceToken:                 "trace-token",
				ClientInfo:                 "client info",
				Language:                   "pl-PL",
				TimeZone:                   "Asia/Tokyo",
				NaiveTimeZone:              "UTC",
				CustomClientName:           "client_name",
				AccessToken:                "token_test",
				DisableExplicitPrepare:     true,
				ForwardAuthorizationHeader: true,
				QueryTimeout:               &[]time.Duration{5 * time.Minute}[0],
				HeartbeatInterval:          &[]time.Duration{2 * time.Minute}[0],
				RequestRetryTimeout:        &[]time.Duration{90 * time.Second}[0],
				RequestRetryMaxAttempts:    &[]int{4}[0],
				Roles:                      map[string]string{"catalog1": "role1", "catalog2": "role2"},
			},
		},
		{
			name: "HTTPS with Kerberos and SSL cert path",
			config: &Config{
				ServerURI:                  "https://foobar@localhost:8080",
				Source:                     "trino-go-client",
				Catalog:                    "test_catalog",
				Schema:                     "test_schema",
				SessionProperties:          map[string]string{"session_property_one": "1", "session_property_two": "2"},
				ExtraCredentials:           map[string]string{"extra_credential_one": "1", "extra_credential_two": "2"},
				ClientTags:                 []string{"tag1", "tag2", "tag3"},
				KerberosEnabled:            true, // Requires HTTPS
				KerberosKeytabPath:         "kerberos-path",
				KerberosPrincipal:          "kerberos-pricipal",
				KerberosRemoteServiceName:  "kerberos-remote-service-name",
				KerberosRealm:              "kerberos-realm",
				KerberosConfigPath:         "kerberos-config-path",
				SSLCertPath:                "ssl-cert-path",
				AccessToken:                "token_test",
				DisableExplicitPrepare:     true,
				ForwardAuthorizationHeader: true,
				QueryTimeout:               &[]time.Duration{5 * time.Minute}[0],
				HeartbeatInterval:          &[]time.Duration{2 * time.Minute}[0],
			},
		},
		{
			name: "HTTPS with SSL cert string (alternative to cert path)",
			config: &Config{
				ServerURI: "https://localhost:8080",
				Source:    "trino-go-client",
				SSLCert:   "-----BEGIN CERTIFICATE-----\ntest-cert-data\n-----END CERTIFICATE-----",
			},
		},
		{
			name: "HTTPS with client certificate path and CA verification",
			config: &Config{
				ServerURI:         "https://foobar@localhost:8080",
				Source:            "trino-go-client",
				SSLClientCertPath: "client-cert-path",
				SSLClientKeyPath:  "client-key-path",
				SSLVerification:   SSLVerificationCA,
			},
		},
		{
			name: "HTTPS with inline client certificate and key",
			config: &Config{
				ServerURI:     "https://localhost:8080",
				Source:        "trino-go-client",
				SSLClientCert: "-----BEGIN CERTIFICATE-----\ntest-client-cert-data\n-----END CERTIFICATE-----",
				SSLClientKey:  "-----BEGIN PRIVATE KEY-----\ntest-client-key-data\n-----END PRIVATE KEY-----",
			},
		},
		{
			name: "HTTP with HTTP proxy",
			config: &Config{
				ServerURI: "http://localhost:8080",
				Source:    "trino-go-client",
				HTTPProxy: "proxy.example.com:3128",
			},
		},
		{
			name: "HTTPS with SOCKS proxy",
			config: &Config{
				ServerURI:  "https://localhost:8080",
				Source:     "trino-go-client",
				SOCKSProxy: "10.0.0.1:1080",
			},
		},
		{
			name: "HTTP with explicit default boolean values",
			config: &Config{
				ServerURI:                  "http://localhost:8080",
				Source:                     "trino-go-client",
				DisableExplicitPrepare:     false,
				ForwardAuthorizationHeader: false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dsn, err := tt.config.FormatDSN()
			require.NoError(t, err)
			got, err := ParseDSN(dsn)
			require.NoError(t, err)
			assert.Equal(t, tt.config, got)
		})
	}
}

func TestParseDSNToConfigAllFieldsHandled(t *testing.T) {
	t.Parallel()
	// Some options cannot be combined, so the fields are spread over DSNs that
	// are each valid.
	complexDSN := "https://user:pass@localhost:8080/?" +
		"source=test-source&" +
		"catalog=test_catalog&" +
		"schema=test_schema&" +
		"session_properties=prop1%3Avalue1%3Bprop2%3Avalue2&" +
		"extra_credentials=cred1%3Asecret1%3Bcred2%3Asecret2&" +
		"clientTags=tag1%2Ctag2%2Ctag3&" +
		"trace_token=trace-123&" +
		"client_info=test%20client%20info&" +
		"language=en-US&" +
		"timezone=Asia%2FTokyo&" +
		"naiveTimeZone=%2B05%3A30&" +
		"resourceEstimates=EXECUTION_TIME%3A10m%3BPEAK_MEMORY%3A1GB&" +
		"KerberosEnabled=true&" +
		"KerberosKeytabPath=/path/to/keytab&" +
		"KerberosPrincipal=user%40REALM.COM&" +
		"KerberosRemoteServiceName=trino-service&" +
		"KerberosRealm=REALM.COM&" +
		"KerberosConfigPath=/etc/krb5.conf&" +
		"KerberosServicePrincipalPattern=HTTP%40%24%7BHOST%7D&" +
		"KerberosUseCanonicalHostname=false&" +
		"SSLCertPath=/path/to/cert.pem&" +
		"SSLClientCertPath=/path/to/client-cert.pem&" +
		"SSLClientKeyPath=/path/to/client-key.pem&" +
		"SSLVerification=CA&" +
		"httpProxy=proxy.example.com%3A3128&" +
		"accessToken=jwt-token-here&" +
		"explicitPrepare=false&" +
		"validateConnection=false&" +
		"forwardAuthorizationHeader=true&" +
		"query_timeout=5m30s&" +
		"request_retry_timeout=90s&" +
		"request_retry_max_attempts=4&" +
		"heartbeat_interval=45s&" +
		"roles=catalog1%3Arole1%3Bcatalog2%3Arole2"
	externalAuthenticationDSN := "https://localhost:8080/?" +
		"KerberosCredentialCachePath=/tmp/krb5cc_1000&" +
		"SSLCert=-----BEGIN%20CERTIFICATE-----test-cert-----END%20CERTIFICATE-----&" +
		"SSLClientCert=-----BEGIN%20CERTIFICATE-----test-client-cert-----END%20CERTIFICATE-----&" +
		"SSLClientKey=-----BEGIN%20PRIVATE%20KEY-----test-client-key-----END%20PRIVATE%20KEY-----&" +
		"socksProxy=proxy.example.com%3A1080&" +
		"externalAuthentication=true&" +
		"externalAuthenticationTimeout=5m"
	clientCredentialsDSN := "https://localhost:8080/?" +
		"custom_client=test_client&" +
		"oauth2ClientId=client-id&" +
		"oauth2ClientSecret=client-secret&" +
		"oauth2TokenEndpoint=https%3A%2F%2Fidp.example.com%2Ftoken&" +
		"oauth2Scope=openid%20profile"

	config, err := ParseDSN(complexDSN)
	require.NoError(t, err)
	externalAuthenticationConfig, err := ParseDSN(externalAuthenticationDSN)
	require.NoError(t, err)
	clientCredentialsConfig, err := ParseDSN(clientCredentialsDSN)
	require.NoError(t, err)

	configs := []reflect.Value{
		reflect.ValueOf(config).Elem(),
		reflect.ValueOf(externalAuthenticationConfig).Elem(),
		reflect.ValueOf(clientCredentialsConfig).Elem(),
	}
	configType := configs[0].Type()

	for i := 0; i < configType.NumField(); i++ {
		if configType.Field(i).Tag.Get("dsn") == "-" {
			continue
		}
		isSet := slices.ContainsFunc(configs, func(v reflect.Value) bool { return !v.Field(i).IsZero() })
		assert.True(t, isSet, "Field %s should be set by one of the test DSNs - add it to a test DSN and ParseDSNToConfig", configType.Field(i).Name)
	}

	assert.Equal(t, "https://user:pass@localhost:8080", config.ServerURI)
	assert.Equal(t, "test-source", config.Source)
	assert.Equal(t, "test_catalog", config.Catalog)
	assert.Equal(t, "test_schema", config.Schema)
	assert.Equal(t, map[string]string{"prop1": "value1", "prop2": "value2"}, config.SessionProperties)
	assert.Equal(t, map[string]string{"cred1": "secret1", "cred2": "secret2"}, config.ExtraCredentials)
	assert.Equal(t, []string{"tag1", "tag2", "tag3"}, config.ClientTags)
	assert.Equal(t, "trace-123", config.TraceToken)
	assert.Equal(t, "test client info", config.ClientInfo)
	assert.Equal(t, "en-US", config.Language)
	assert.Equal(t, "Asia/Tokyo", config.TimeZone)
	assert.Equal(t, "+05:30", config.NaiveTimeZone)
	assert.Equal(t, map[string]string{"EXECUTION_TIME": "10m", "PEAK_MEMORY": "1GB"}, config.ResourceEstimates)
	assert.Equal(t, "test_client", clientCredentialsConfig.CustomClientName)
	assert.Equal(t, true, config.KerberosEnabled)
	assert.Equal(t, "/path/to/keytab", config.KerberosKeytabPath)
	assert.Equal(t, "user@REALM.COM", config.KerberosPrincipal)
	assert.Equal(t, "trino-service", config.KerberosRemoteServiceName)
	assert.Equal(t, "REALM.COM", config.KerberosRealm)
	assert.Equal(t, "/etc/krb5.conf", config.KerberosConfigPath)
	assert.Equal(t, "/tmp/krb5cc_1000", externalAuthenticationConfig.KerberosCredentialCachePath)
	assert.Equal(t, "HTTP@${HOST}", config.KerberosServicePrincipalPattern)
	assert.True(t, config.KerberosDisableCanonicalHostname)
	assert.Equal(t, "/path/to/cert.pem", config.SSLCertPath)
	assert.Equal(t, "-----BEGIN CERTIFICATE-----test-cert-----END CERTIFICATE-----", externalAuthenticationConfig.SSLCert)
	assert.Equal(t, "/path/to/client-cert.pem", config.SSLClientCertPath)
	assert.Equal(t, "-----BEGIN CERTIFICATE-----test-client-cert-----END CERTIFICATE-----", externalAuthenticationConfig.SSLClientCert)
	assert.Equal(t, "/path/to/client-key.pem", config.SSLClientKeyPath)
	assert.Equal(t, "-----BEGIN PRIVATE KEY-----test-client-key-----END PRIVATE KEY-----", externalAuthenticationConfig.SSLClientKey)
	assert.Equal(t, SSLVerificationCA, config.SSLVerification)
	assert.Equal(t, "proxy.example.com:3128", config.HTTPProxy)
	assert.Equal(t, "proxy.example.com:1080", externalAuthenticationConfig.SOCKSProxy)
	assert.Equal(t, "jwt-token-here", config.AccessToken)
	assert.Equal(t, true, config.DisableExplicitPrepare)
	assert.Equal(t, true, config.SkipConnectionValidation)
	assert.Equal(t, true, config.ForwardAuthorizationHeader)
	assert.NotNil(t, config.QueryTimeout)
	assert.Equal(t, 5*time.Minute+30*time.Second, *config.QueryTimeout)
	assert.NotNil(t, config.RequestRetryTimeout)
	assert.Equal(t, 90*time.Second, *config.RequestRetryTimeout)
	assert.NotNil(t, config.RequestRetryMaxAttempts)
	assert.Equal(t, 4, *config.RequestRetryMaxAttempts)
	assert.NotNil(t, config.HeartbeatInterval)
	assert.Equal(t, 45*time.Second, *config.HeartbeatInterval)
	assert.Equal(t, map[string]string{"catalog1": "role1", "catalog2": "role2"}, config.Roles)
	assert.True(t, externalAuthenticationConfig.ExternalAuthentication)
	require.NotNil(t, externalAuthenticationConfig.ExternalAuthenticationTimeout)
	assert.Equal(t, 5*time.Minute, *externalAuthenticationConfig.ExternalAuthenticationTimeout)
	assert.Equal(t, "client-id", clientCredentialsConfig.OAuth2ClientID)
	assert.Equal(t, "client-secret", clientCredentialsConfig.OAuth2ClientSecret)
	assert.Equal(t, "https://idp.example.com/token", clientCredentialsConfig.OAuth2TokenEndpoint)
	assert.Equal(t, "openid profile", clientCredentialsConfig.OAuth2Scope)
}

func TestParseDSNPasswordRequiresTLS(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		dsn     string
		wantErr string
	}{
		{
			name:    "http with password",
			dsn:     "http://user:secret@localhost:8080",
			wantErr: "trino: TLS/SSL is required for authentication with username and password",
		},
		{
			name: "http with username only",
			dsn:  "http://user@localhost:8080",
		},
		{
			name: "https with password",
			dsn:  "https://user:secret@localhost:8080",
		},
		{
			name: "http with empty password",
			dsn:  "http://user:@localhost:8080",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseDSN(tt.dsn)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			assert.EqualError(t, err, tt.wantErr)
		})
	}
}

func TestCredentialsRequireTLS(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		dsn    string
		config Config
	}{
		{"access token", "http://localhost:8080?accessToken=token", Config{AccessToken: "token"}},
		{"forward authorization header", "http://localhost:8080?forwardAuthorizationHeader=true", Config{ForwardAuthorizationHeader: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseDSN(tc.dsn)
			assert.ErrorContains(t, err, "TLS/SSL is required")

			tc.config.ServerURI = "http://localhost:8080"
			_, err = NewConnector(&tc.config)
			assert.ErrorContains(t, err, "TLS/SSL is required")
		})
	}
}

// A cluster without authentication can still pass extra credentials to
// connectors.
func TestExtraCredentialsAllowedOverHTTP(t *testing.T) {
	t.Parallel()
	_, err := ParseDSN("http://localhost:8080?extra_credentials=a%3Ab")
	assert.NoError(t, err)
	_, err = NewConnector(&Config{ServerURI: "http://localhost:8080", ExtraCredentials: map[string]string{"a": "b"}})
	assert.NoError(t, err)
}

func TestInvalidExtraCredentials(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		credentials map[string]string
		wantErr     string
	}{
		{
			name:        "empty value",
			credentials: map[string]string{"valid": "a", "emptyValue": ""},
			wantErr:     "trino: extra_credentials value is empty",
		},
		{
			name:        "unprintable value",
			credentials: map[string]string{"unprintableValue": "😊"},
			wantErr:     "trino: extra_credentials value for key contains spaces or is not printable ASCII",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &Config{
				ServerURI:        "http://foobar@localhost:8080",
				ExtraCredentials: tc.credentials,
			}
			dsn, err := c.FormatDSN()
			require.NoError(t, err)
			db, err := sql.Open("trino", dsn)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })

			err = db.Ping()

			assert.EqualError(t, err, tc.wantErr)
		})
	}
	t.Run("semicolon splits credential tail into key", func(t *testing.T) {
		db, err := sql.Open("trino", "http://foobar@localhost:8080?extra_credentials=token%3Afirst%3BDummyTail%3Ahas+space")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		err = db.Ping()
		require.EqualError(t, err, "trino: extra_credentials value for key contains spaces or is not printable ASCII")
	})
}

func TestInvalidHeaderKeys(t *testing.T) {
	t.Parallel()
	invalidKeys := []struct {
		name    string
		key     string
		wantErr string
	}{
		{name: "empty", key: "", wantErr: "key is empty"},
		{name: "equals sign", key: "a=b", wantErr: `key "a=b" must not contain '='`},
		{name: "comma", key: "a,b", wantErr: `key "a,b" must not contain ','`},
		{name: "injected pair", key: "a=1,b", wantErr: `key "a=1,b" must not contain '='`},
		{name: "space", key: "a b", wantErr: `key "a b" contains spaces or is not printable ASCII`},
		{name: "tab", key: "a\tb", wantErr: `key "a\tb" contains spaces or is not printable ASCII`},
		{name: "carriage return", key: "a\rb", wantErr: `key "a\rb" contains spaces or is not printable ASCII`},
		{name: "newline", key: "a\nb", wantErr: `key "a\nb" contains spaces or is not printable ASCII`},
		{name: "delete", key: "a\x7fb", wantErr: `key "a\x7fb" contains spaces or is not printable ASCII`},
		{name: "non-ASCII", key: "😊", wantErr: `key "😊" contains spaces or is not printable ASCII`},
	}
	parameters := []struct {
		name string
		set  func(*Config, map[string]string)
	}{
		{name: "session_properties", set: func(c *Config, m map[string]string) { c.SessionProperties = m }},
		{name: "extra_credentials", set: func(c *Config, m map[string]string) { c.ExtraCredentials = m }},
		{name: "roles", set: func(c *Config, m map[string]string) { c.Roles = m }},
	}

	for _, parameter := range parameters {
		for _, tc := range invalidKeys {
			t.Run(parameter.name+"/"+tc.name, func(t *testing.T) {
				wantErr := "trino: " + parameter.name + " " + tc.wantErr
				if parameter.name == "extra_credentials" {
					// The key may hold credential text, so it is not quoted.
					wantErr = strings.Replace(wantErr, "key "+strconv.Quote(tc.key)+" ", "key ", 1)
				}
				newConfig := func() *Config {
					c := &Config{ServerURI: "http://foobar@localhost:8080"}
					parameter.set(c, map[string]string{"valid": "v", tc.key: "v"})
					return c
				}

				_, err := NewConnector(newConfig())
				assert.EqualError(t, err, wantErr, "NewConnector")

				_, err = newConfig().FormatDSN()
				assert.EqualError(t, err, wantErr, "FormatDSN")

				dsn := "http://foobar@localhost:8080?" + url.Values{parameter.name: {"valid:v;" + tc.key + ":v"}}.Encode()
				_, err = ParseDSN(dsn)
				assert.EqualError(t, err, wantErr, "ParseDSN")
			})
		}
	}
}

func TestInvalidClientTags(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		tags    []string
		wantErr string
	}{
		{"comma", []string{"valid", "a,b"}, `trino: clientTags tag "a,b" must not contain ','`},
		{"empty", []string{"valid", ""}, "trino: clientTags tag is empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			conf := &Config{
				ServerURI:  "http://foobar@localhost:8080",
				ClientTags: tc.tags,
			}

			_, err := NewConnector(conf)
			assert.EqualError(t, err, tc.wantErr, "NewConnector")

			_, err = conf.FormatDSN()
			assert.EqualError(t, err, tc.wantErr, "FormatDSN")
		})
	}
}

func TestInvalidResourceEstimates(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		estimates map[string]string
		wantErr   string
	}{
		{
			name:      "empty name",
			estimates: map[string]string{"": "10m"},
			wantErr:   "trino: resourceEstimates key is empty",
		},
		{
			name:      "empty estimate",
			estimates: map[string]string{"EXECUTION_TIME": ""},
			wantErr:   "trino: resourceEstimates value is empty",
		},
		{
			name:      "name with equals sign",
			estimates: map[string]string{"EXECUTION=TIME": "10m"},
			wantErr:   `trino: resourceEstimates key "EXECUTION=TIME" must not contain '='`,
		},
		{
			name:      "name with comma",
			estimates: map[string]string{"EXECUTION_TIME,CPU_TIME": "10m"},
			wantErr:   `trino: resourceEstimates key "EXECUTION_TIME,CPU_TIME" must not contain ','`,
		},
		{
			name:      "name with space",
			estimates: map[string]string{"EXECUTION TIME": "10m"},
			wantErr:   `trino: resourceEstimates key "EXECUTION TIME" contains spaces or is not printable ASCII`,
		},
		{
			name:      "estimate with space",
			estimates: map[string]string{"EXECUTION_TIME": "10 m"},
			wantErr:   `trino: resourceEstimates value for key "EXECUTION_TIME" contains spaces or is not printable ASCII`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			conf := &Config{
				ServerURI:         "http://foobar@localhost:8080",
				ResourceEstimates: tc.estimates,
			}

			_, err := NewConnector(conf)
			assert.EqualError(t, err, tc.wantErr, "NewConnector")

			_, err = conf.FormatDSN()
			assert.EqualError(t, err, tc.wantErr, "FormatDSN")

			var entries []string
			for name, estimate := range tc.estimates {
				entries = append(entries, name+mapKeySeparator+estimate)
			}
			_, err = ParseDSN("http://foobar@localhost:8080?" + url.Values{resourceEstimatesConfig: {strings.Join(entries, mapEntrySeparator)}}.Encode())
			assert.EqualError(t, err, tc.wantErr, "ParseDSN")
		})
	}
}

func TestConnErrorDSN(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		dsn  string
	}{
		{name: "malformed", dsn: "://"},
		{name: "unknown client", dsn: "http://localhost?custom_client=unknown"},
		{name: "http password", dsn: "http://user:secret@localhost:8080"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// A DSN that does not parse fails in sql.Open, the rest on first use.
			db, err := sql.Open("trino", tc.dsn)
			if err == nil {
				t.Cleanup(func() { require.NoError(t, db.Close()) })
				_, err = db.Query("SELECT 1")
			}

			assert.Errorf(t, err, "test dsn is supposed to fail: %s", tc.dsn)
		})
	}
}

// A custom client uses its own transport, so TLS settings in the DSN would be
// silently ignored.
func TestCustomClientTLSConflicts(t *testing.T) {
	t.Parallel()
	require.NoError(t, RegisterCustomClient("tls-conflict", &http.Client{}))
	t.Cleanup(func() { DeregisterCustomClient("tls-conflict") })
	const wantErr = "SSLCert, SSLCertPath, client certificates and SSLVerification cannot be combined with a custom client"

	for name, query := range map[string]string{
		"SSL cert":         "SSLCert=PEM",
		"SSL cert path":    "SSLCertPath=%2Fcert.pem",
		"client cert":      "SSLClientCert=PEM&SSLClientKey=PEM",
		"client cert path": "SSLClientCertPath=%2Fclient.pem&SSLClientKeyPath=%2Fclient-key.pem",
		"client key only":  "SSLClientKeyPath=%2Fclient-key.pem",
		"verification":     "SSLVerification=NONE",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := sql.Open("trino", "https://localhost:8443?custom_client=tls-conflict&"+query)
			assert.ErrorContains(t, err, wantErr)
		})
	}
}

func TestRegisterCustomClientReserved(t *testing.T) {
	t.Parallel()
	for _, tc := range []string{"true", "false"} {
		t.Run(fmt.Sprintf("%v", tc), func(t *testing.T) {
			require.Errorf(t,
				RegisterCustomClient(tc, &http.Client{}),
				"client key name supposed to fail: %s", tc)
		})
	}
}

func TestHeartbeatIntervalDSNParse(t *testing.T) {
	t.Parallel()
	base := "http://user@127.0.0.1:9"

	for _, tc := range []struct {
		name    string
		query   string
		wantErr string
	}{
		{name: "invalid duration", query: "heartbeat_interval=not_a_duration", wantErr: "invalid duration for heartbeat_interval"},
		{name: "zero", query: "heartbeat_interval=0s", wantErr: "heartbeat_interval must be positive"},
		{name: "negative", query: "heartbeat_interval=-30s", wantErr: "heartbeat_interval must be positive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseDSN(base + "/?" + tc.query)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}

	t.Run("valid", func(t *testing.T) {
		cfg, err := ParseDSN(base + "/?heartbeat_interval=750ms")
		require.NoError(t, err)
		require.NotNil(t, cfg.HeartbeatInterval)
		assert.Equal(t, 750*time.Millisecond, *cfg.HeartbeatInterval)
	})
}

func TestHeartbeatIntervalFormatDSNRoundTrip(t *testing.T) {
	t.Parallel()
	hb := 90 * time.Second
	c := &Config{
		ServerURI:         "http://user@localhost:8080",
		HeartbeatInterval: &hb,
	}
	dsn, err := c.FormatDSN()
	require.NoError(t, err)

	got, err := ParseDSN(dsn)
	require.NoError(t, err)
	require.NotNil(t, got.HeartbeatInterval)
	assert.Equal(t, 90*time.Second, *got.HeartbeatInterval)
}

func TestHeartbeatIntervalOpenRejectsInvalidDSN(t *testing.T) {
	t.Parallel()
	_, err := sql.Open("trino", "http://user@127.0.0.1:9/?heartbeat_interval=0s")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "heartbeat_interval must be positive")
}

func TestRequestRetryTimeoutDSNParse(t *testing.T) {
	t.Parallel()
	base := "http://user@127.0.0.1:9"

	_, err := ParseDSN(base + "/?request_retry_timeout=not_a_duration")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid timeout for request_retry_timeout")

	for _, v := range []string{"0s", "-1s"} {
		_, err = ParseDSN(base + "/?request_retry_timeout=" + v)
		require.Error(t, err, v)
		assert.Contains(t, err.Error(), "request_retry_timeout must be positive")
	}

	cfg, err := ParseDSN(base + "/?request_retry_timeout=750ms")
	require.NoError(t, err)
	require.NotNil(t, cfg.RequestRetryTimeout)
	assert.Equal(t, 750*time.Millisecond, *cfg.RequestRetryTimeout)
}

func TestRequestRetryMaxAttemptsDSN(t *testing.T) {
	t.Parallel()
	base := "http://user@127.0.0.1:9/?request_retry_max_attempts="
	for _, v := range []string{"0", "-1", "many"} {
		_, err := ParseDSN(base + v)
		require.Error(t, err, v)
		assert.Contains(t, err.Error(), "request_retry_max_attempts must be a positive integer")
	}

	c := &Config{ServerURI: "http://user@localhost:8080", RequestRetryMaxAttempts: &[]int{7}[0]}
	dsn, err := c.FormatDSN()
	require.NoError(t, err)
	got, err := ParseDSN(dsn)
	require.NoError(t, err)
	require.NotNil(t, got.RequestRetryMaxAttempts)
	assert.Equal(t, 7, *got.RequestRetryMaxAttempts)
}

func TestRequestRetryTimeoutFormatDSNRoundTrip(t *testing.T) {
	t.Parallel()
	c := &Config{
		ServerURI:           "http://user@localhost:8080",
		RequestRetryTimeout: &[]time.Duration{90 * time.Second}[0],
	}
	dsn, err := c.FormatDSN()
	require.NoError(t, err)
	assert.Contains(t, dsn, "request_retry_timeout=1m30s")

	got, err := ParseDSN(dsn)
	require.NoError(t, err)
	require.NotNil(t, got.RequestRetryTimeout)
	assert.Equal(t, 90*time.Second, *got.RequestRetryTimeout)
}

func TestSSLCertPath(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("trino", "https://localhost:9?SSLCertPath=/tmp/invalid_test.cert")
	require.NoError(t, err)

	t.Cleanup(func() {
		assert.NoError(t, db.Close())
	})

	want := "Error loading SSL Cert File"
	err = db.Ping()
	require.Error(t, err)
	require.Contains(t, err.Error(), want)
}

func TestEmptySSLCertPathIsRejected(t *testing.T) {
	t.Parallel()
	for name, content := range map[string]string{"empty": "", "blank": "\n"} {
		for _, mode := range []string{SSLVerificationFull, SSLVerificationCA} {
			t.Run(name+" "+mode, func(t *testing.T) {
				t.Parallel()
				certPath := filepath.Join(t.TempDir(), "certificate.pem")
				require.NoError(t, os.WriteFile(certPath, []byte(content), 0o600))
				config := Config{ServerURI: "https://localhost:9", SSLCertPath: certPath, SSLVerification: mode}

				_, err := config.TLSConfig()

				assert.EqualError(t, err, fmt.Sprintf("trino: SSL Cert File %q is empty", certPath))
			})
		}
	}
}

func TestSSLCertTrustsServer(t *testing.T) {
	t.Parallel()
	fc := newFakeTLSCoordinator(t)
	fc.respond(statementPage(), resultPage([][]any{{1}}))
	certPath := filepath.Join(t.TempDir(), "certificate.pem")
	require.NoError(t, os.WriteFile(certPath, []byte(fc.certificatePEM()), 0o600))

	cases := []struct {
		name    string
		config  Config
		wantErr string
	}{
		{name: "inline certificate", config: Config{SSLCert: fc.certificatePEM()}},
		{name: "certificate path", config: Config{SSLCertPath: certPath}},
		{name: "no certificate", wantErr: "certificate"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config := tc.config
			config.ServerURI = fc.url()
			dsn, err := config.FormatDSN()
			require.NoError(t, err)
			db, err := sql.Open("trino", dsn)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })

			rows, err := db.Query("SELECT 1")

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []int{1}, collectInts(t, rows))
		})
	}
}

func TestSSLVerificationModeInvalid(t *testing.T) {
	t.Parallel()
	_, err := sql.Open("trino", "https://localhost:9?SSLVerification=bogus")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid SSL verification mode")
}

func TestSSLClientCertKeyPairingRejected(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		query string
	}{
		{name: "cert without key", query: "SSLClientCert=" + url.QueryEscape(sampleCertificatePEM)},
		{name: "key without cert", query: "SSLClientKey=sample-key"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sql.Open("trino", "https://localhost:9?"+tc.query)
			assert.ErrorContains(t, err, "must be specified together")
		})
	}
}

func TestSSLClientCertificate(t *testing.T) {
	t.Parallel()
	fc := newFakeMTLSCoordinator(t)
	fc.respond(statementPage(), resultPage([][]any{{1}}))

	cases := []struct {
		name       string
		withClient bool
	}{
		{name: "with client certificate", withClient: true},
		{name: "without client certificate", withClient: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config := Config{ServerURI: fc.url(), SSLCert: fc.certificatePEM()}
			if tc.withClient {
				config.SSLClientCert = fc.clientCertificatePEM()
				config.SSLClientKey = fc.clientPrivateKeyPEM()
			}
			dsn, err := config.FormatDSN()
			require.NoError(t, err)
			db, err := sql.Open("trino", dsn)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })

			rows, err := db.Query("SELECT 1")

			if !tc.withClient {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []int{1}, collectInts(t, rows))
		})
	}
}

// The coordinator's certificate names a host other than the one dialed.
func TestSSLVerificationModes(t *testing.T) {
	t.Parallel()
	fc := newFakeTLSCoordinatorForHost(t, "example.com")
	fc.respond(statementPage(), resultPage([][]any{{1}}))

	cases := []struct {
		name    string
		mode    string
		trusted bool
		wantErr string
	}{
		{name: "full rejects hostname mismatch", mode: SSLVerificationFull, trusted: true, wantErr: "certificate"},
		{name: "ca skips hostname check", mode: SSLVerificationCA, trusted: true},
		{name: "ca rejects untrusted chain", mode: SSLVerificationCA, wantErr: "certificate"},
		{name: "none skips all checks", mode: SSLVerificationNone},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config := Config{ServerURI: fc.url(), SSLVerification: tc.mode}
			if tc.trusted {
				config.SSLCert = fc.certificatePEM()
			}
			dsn, err := config.FormatDSN()
			require.NoError(t, err)
			db, err := sql.Open("trino", dsn)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })

			rows, err := db.Query("SELECT 1")

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []int{1}, collectInts(t, rows))
		})
	}
}

// http.ProxyFromEnvironment reads the environment once per process and skips
// loopback hosts, so a request through an environment proxy cannot be tested.
func TestTLSTransportKeepsDefaultTransportSettings(t *testing.T) {
	t.Parallel()
	conn, err := newConnFromConfig(&Config{ServerURI: "https://localhost:8443", SSLVerification: SSLVerificationNone}, nil, nil, &driverTransport{})
	require.NoError(t, err)

	transport, ok := conn.httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	assert.NotNil(t, transport.Proxy)
	assert.True(t, transport.ForceAttemptHTTP2)
	assert.Equal(t, http.DefaultTransport.(*http.Transport).TLSHandshakeTimeout, transport.TLSHandshakeTimeout)
	assert.True(t, transport.TLSClientConfig.InsecureSkipVerify)
}

// ParseDSN used to turn "" or "localhost:8080" into the ServerURI "://",
// which FormatDSN then refused and which only failed at the first request.
func TestParseDSNRequiresSchemeAndHost(t *testing.T) {
	t.Parallel()
	for _, dsn := range []string{"", "localhost", "/hive/default", "?source=app", "http://", "http:///hive"} {
		_, err := ParseDSN(dsn)
		assert.ErrorContains(t, err, "expected scheme://host[:port]", "DSN %q", dsn)
	}
}

// Go drops a query pair with an unencoded ';', so ParseDSN used to return an
// empty map for these parameters and no error.
func TestParseDSNRejectsUnencodedSemicolon(t *testing.T) {
	t.Parallel()
	for _, query := range []string{
		"session_properties=query_priority:3;query_max_run_time:7m",
		"extra_credentials=a:1;b:2",
		"roles=system:ALL;memory:ALL",
		"resourceEstimates=EXECUTION_TIME:1m;CPU_TIME:2m",
		"catalog=tpch&roles=system:ALL;memory:ALL&schema=sf1",
	} {
		_, err := ParseDSN("http://user@localhost:8080?" + query)
		assert.ErrorContains(t, err, "';' as %3B", "query %q", query)
		assert.ErrorContains(t, err, "invalid semicolon separator in query", "query %q", query)
	}
}

func TestParseDSNAcceptsEncodedSemicolon(t *testing.T) {
	t.Parallel()
	config, err := ParseDSN("http://user@localhost:8080?" +
		"session_properties=query_priority:3%3Bquery_max_run_time:7m" +
		"&extra_credentials=a:1%3Bb:2" +
		"&roles=system:ALL%3Bmemory:ALL" +
		"&resourceEstimates=EXECUTION_TIME:1m%3BCPU_TIME:2m")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"query_priority": "3", "query_max_run_time": "7m"}, config.SessionProperties)
	assert.Equal(t, map[string]string{"a": "1", "b": "2"}, config.ExtraCredentials)
	assert.Equal(t, map[string]string{"system": "ALL", "memory": "ALL"}, config.Roles)
	assert.Equal(t, map[string]string{"EXECUTION_TIME": "1m", "CPU_TIME": "2m"}, config.ResourceEstimates)
}

func TestFormatDSNEncodesSemicolons(t *testing.T) {
	t.Parallel()
	config := &Config{
		ServerURI:         "http://user@localhost:8080",
		SessionProperties: map[string]string{"query_priority": "3", "query_max_run_time": "7m"},
		ExtraCredentials:  map[string]string{"a": "1", "b": "2"},
		Roles:             map[string]string{"system": "ALL", "memory": "ALL"},
		ResourceEstimates: map[string]string{"EXECUTION_TIME": "1m", "CPU_TIME": "2m"},
	}
	dsn, err := config.FormatDSN()
	require.NoError(t, err)
	assert.NotContains(t, dsn, ";")
	parsed, err := ParseDSN(dsn)
	require.NoError(t, err)
	assert.Equal(t, config.SessionProperties, parsed.SessionProperties)
	assert.Equal(t, config.ExtraCredentials, parsed.ExtraCredentials)
	assert.Equal(t, config.Roles, parsed.Roles)
	assert.Equal(t, config.ResourceEstimates, parsed.ResourceEstimates)
}

// The DSN separates entries with ';' and a key from its value with the first
// ':', so FormatDSN used to write entries that ParseDSN read back as others,
// or refused.
func TestFormatDSNRejectsEntriesItCannotExpress(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		config Config
	}{
		{"session property key with colon", Config{SessionProperties: map[string]string{"a:b": "c"}}},
		{"session property key with semicolon", Config{SessionProperties: map[string]string{"a;b": "c"}}},
		{"session property value with semicolon", Config{SessionProperties: map[string]string{"a": "b;c"}}},
		{"extra credential key with semicolon", Config{ExtraCredentials: map[string]string{"k;": "v"}}},
		{"role catalog with colon", Config{Roles: map[string]string{"c:d": "r"}}},
		{"role with semicolon", Config{Roles: map[string]string{"c": "r;s"}}},
		{"resource estimate key with colon", Config{ResourceEstimates: map[string]string{"a:b": "1"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.config.ServerURI = "http://user@localhost"
			_, err := tc.config.FormatDSN()
			assert.ErrorContains(t, err, "cannot be expressed in a DSN")

			// The same Config is fine for a Connector.
			_, err = NewConnector(&tc.config)
			assert.NoError(t, err)
		})
	}
}

func TestFormatDSNKeepsColonsInValues(t *testing.T) {
	t.Parallel()
	config := &Config{
		ServerURI:         "http://user@localhost",
		SessionProperties: map[string]string{"a": "b:c"},
		Roles:             map[string]string{"hive": "x:y"},
	}
	dsn, err := config.FormatDSN()
	require.NoError(t, err)
	parsed, err := ParseDSN(dsn)
	require.NoError(t, err)
	assert.Equal(t, config.SessionProperties, parsed.SessionProperties)
	assert.Equal(t, config.Roles, parsed.Roles)
}

// A Config without a server used to format into a DSN that ParseDSN refuses,
// and NewConnector accepted it and failed at the first request.
func TestConfigRequiresSchemeAndHost(t *testing.T) {
	t.Parallel()
	for _, serverURI := range []string{"", "localhost:8080", "http://", "/hive"} {
		config := &Config{ServerURI: serverURI, Source: "app"}
		_, err := config.FormatDSN()
		assert.ErrorContains(t, err, "ServerURI must have a scheme and a host", "ServerURI %q", serverURI)
		_, err = NewConnector(config)
		assert.ErrorContains(t, err, "ServerURI must have a scheme and a host", "ServerURI %q", serverURI)
	}
}

func TestConfigurationErrorsDoNotContainCredentials(t *testing.T) {
	t.Parallel()
	for _, dsn := range []string{
		"https://alice:S3cretPassw0rd@coordinator.example:80a?accessToken=eyJDUMMYTOKEN",
		"https://alice@coordinator.example?extra_credentials=S3cretExtraCredWithoutKey",
		"https://coordinator.example?accessToken=eyJDUMMYTOKEN\x7f",
		"https://coordinator.example?httpProxy=alice%3AS3cretPassw0rd%40proxy%3A3128",
	} {
		_, err := ParseDSN(dsn)
		require.Error(t, err)
		for _, secret := range []string{"S3cretPassw0rd", "eyJDUMMYTOKEN", "S3cretExtraCredWithoutKey"} {
			assert.NotContains(t, err.Error(), secret)
		}
	}
	_, err := NewConnector(&Config{ServerURI: "https://alice:S3cretPassw0rd@coordinator.example:80a"})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "S3cretPassw0rd")
	_, err = (&Config{ServerURI: "https://alice:S3cretPassw0rd@coordinator.example:80a"}).FormatDSN()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "S3cretPassw0rd")
}

func TestConfigurationErrorsKeepURLDetailWithoutCredentials(t *testing.T) {
	t.Parallel()
	for _, dsn := range []string{
		"https://coordinator.example:80a",
		"https://coordinator.example:80a?accessToken=eyJDUMMYTOKEN",
	} {
		_, err := ParseDSN(dsn)
		require.Error(t, err, dsn)
		assert.Contains(t, err.Error(), `invalid port ":80a" after host`, dsn)
		assert.NotContains(t, err.Error(), "eyJDUMMYTOKEN", dsn)
	}
	_, err := NewConnector(&Config{ServerURI: "https://coordinator.example:80a"})
	assert.ErrorContains(t, err, `invalid port ":80a" after host`)
	_, err = (&Config{ServerURI: "https://coordinator.example:80a"}).FormatDSN()
	assert.ErrorContains(t, err, `invalid port ":80a" after host`)
}

// Errors for a malformed DSN or extra credential must not quote the password,
// the access token or the credential text.
func TestConfigurationErrorsDoNotQuoteCredentialFragments(t *testing.T) {
	t.Parallel()
	for _, dsn := range []string{
		"https://alice:S3cr#tPassw0rd@trino.example:443?catalog=c",
		"https://alice:S3cr/tPassw0rd@trino.example:443",
		"https://alice:12/S3cret@trino.example",
		"https://alice:12/S3cr/et/extra@trino.example",
		"https://alice:12/S3cr#t@trino.example",
		"https://alice:12/S3cr?et@trino.example",
		"https://alice:12#S3cret@trino.example",
		"https://al/ice:S3cret@trino.example",
		"https://alice:S3cr?tPassw0rd@trino.example:443",
		"https://alice:Pa%zzss@trino.example:443",
		"https://trino.example?extra_credentials=token=S3cr:rest",
		"https://trino.example?extra_credentials=token%20S3cr:rest",
	} {
		_, err := ParseDSN(dsn)
		require.Error(t, err, dsn)
		assert.NotContains(t, err.Error(), "S3cr", dsn)
		assert.NotContains(t, err.Error(), "%zz", dsn)
	}
	for _, conf := range []*Config{
		{ServerURI: "https://alice:S3cr/tPassw0rd@trino.example:443"},
		{ServerURI: "https://alice:12/S3cret@trino.example"},
		{ServerURI: "https://alice:12/S3cr#t@trino.example"},
		{ServerURI: "https://alice:12/S3cr?et@trino.example"},
		{ServerURI: "https://al/ice:S3cret@trino.example"},
		{ServerURI: "https://trino.example", ExtraCredentials: map[string]string{"token=S3cr": "x"}},
	} {
		_, err := NewConnector(conf)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "S3cr")
	}
	for _, conf := range []*Config{
		{ServerURI: "https://alice:S3cr/tPassw0rd@trino.example:443"},
		{ServerURI: "https://alice:12/S3cret@trino.example"},
		{ServerURI: "https://alice:12/S3cr#t@trino.example"},
		{ServerURI: "https://alice:12/S3cr?et@trino.example"},
		{ServerURI: "https://al/ice:S3cret@trino.example"},
		{ServerURI: "https://alice:Pa%zzss@trino.example:443"},
		{ServerURI: "https://trino.example", ExtraCredentials: map[string]string{"token:S3cr": "x"}},
	} {
		_, err := conf.FormatDSN()
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "S3cr")
		assert.NotContains(t, err.Error(), "%zz")
	}
	for _, dsn := range []string{
		"https://trino.example?accessToken=S3cr%zz",
		"https://trino.example?oauth2ClientSecret=S3cr%A",
		"https://trino.example?bad%zzKey=value",
	} {
		_, err := ParseDSN(dsn)
		require.Error(t, err, dsn)
		assert.ErrorContains(t, err, "invalid URL escape", dsn)
		assert.NotContains(t, err.Error(), "S3cr", dsn)
		assert.NotContains(t, err.Error(), "%zz", dsn)
		assert.NotContains(t, err.Error(), "%A", dsn)
	}
}
