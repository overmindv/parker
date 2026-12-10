package parker

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKafkaSecurityRejectsUnsafeConfigurations(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		config KafkaSecurity
	}{
		{
			name: "production без TLS",
			config: KafkaSecurity{
				Environment: "production",
			},
		},
		{
			name: "PLAIN без TLS",
			config: KafkaSecurity{
				SASLMechanism: "PLAIN",
				Username:      "u",
				Password:      "sensitive",
			},
		},
		{
			name: "неизвестный SASL-механизм",
			config: KafkaSecurity{
				TLS:           true,
				SASLMechanism: "unknown",
				Username:      "u",
				Password:      "sensitive",
			},
		},
		{
			name: "SASL без пароля",
			config: KafkaSecurity{
				TLS:           true,
				SASLMechanism: "SCRAM-SHA-256",
				Username:      "u",
			},
		},
		{
			name: "пароль без SASL-механизма",
			config: KafkaSecurity{
				TLS:      true,
				Password: "sensitive",
			},
		},
		{
			name: "CA-файл без TLS",
			config: KafkaSecurity{
				CAFile: "missing",
			},
		},
		{
			name: "сертификат без ключа",
			config: KafkaSecurity{
				TLS:      true,
				CertFile: "missing",
			},
		},
		{
			name: "отсутствующий CA-файл",
			config: KafkaSecurity{
				TLS:    true,
				CAFile: "missing",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := KafkaClientOptions(tt.config)
			if err == nil {
				t.Fatal("accepted invalid Kafka configuration")
			}
			if strings.Contains(err.Error(), "sensitive") {
				t.Fatal("secret in error")
			}
		})
	}
}

func TestKafkaSecurityIsSharedAndRedacted(t *testing.T) {
	t.Parallel()

	security := KafkaSecurity{
		TLS:           true,
		SASLMechanism: "SCRAM-SHA-512",
		Username:      "private-user",
		Password:      "sensitive",
	}
	if strings.Contains(fmt.Sprintf("%+v %#v", security, security), "sensitive") {
		t.Fatal("secret in formatted config")
	}
	encoded, err := json.Marshal(security)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "sensitive") {
		t.Fatal("secret in JSON config")
	}
	p, err := NewProducer([]string{"localhost:1"}, security)
	if err != nil {
		t.Fatal(err)
	}
	p.Close()
	s, err := NewSubscriber([]string{"localhost:1"}, "g", []string{"t"}, func(_ context.Context, _ string, _ []byte) error { return nil }, discardLog(), security)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
}

//nolint:paralleltest // t.Setenv меняет окружение всего процесса
func TestKafkaSecurityEnvFailsClosed(t *testing.T) {
	t.Setenv("KAFKA_TLS_ENABLED", "typo")
	if _, err := Load(); err == nil {
		t.Fatal("invalid TLS flag accepted")
	}
	t.Setenv("KAFKA_TLS_ENABLED", "true")
	t.Setenv("KAFKA_SASL_MECHANISM", "PLAIN")
	t.Setenv("KAFKA_SASL_USERNAME", "user")
	t.Setenv("KAFKA_SASL_PASSWORD", " secret ")
	o, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if o.KafkaSecurity.Password != " secret " {
		t.Fatal("password whitespace changed")
	}
}

//nolint:paralleltest // t.Setenv меняет окружение всего процесса
func TestLoadProductionWithoutKafkaDoesNotRequireTLS(t *testing.T) {
	t.Setenv("ENV", "production")
	t.Setenv("KAFKA_TLS_ENABLED", "")
	t.Setenv("KAFKA_SASL_MECHANISM", "")
	t.Setenv("KAFKA_SASL_USERNAME", "")
	t.Setenv("KAFKA_SASL_PASSWORD", "")

	if _, err := Load(); err != nil {
		t.Fatalf("сервис без Kafka должен загружаться в production: %v", err)
	}
}

//nolint:paralleltest // t.Setenv меняет окружение всего процесса
func TestDirectKafkaConstructorRequiresTLSInProduction(t *testing.T) {
	t.Setenv("ENV", "production")
	t.Setenv("KAFKA_TLS_ENABLED", "")
	t.Setenv("KAFKA_TLS_CA_FILE", "")
	t.Setenv("KAFKA_TLS_CERT_FILE", "")
	t.Setenv("KAFKA_TLS_KEY_FILE", "")
	t.Setenv("KAFKA_TLS_SERVER_NAME", "")
	t.Setenv("KAFKA_SASL_MECHANISM", "")
	t.Setenv("KAFKA_SASL_USERNAME", "")
	t.Setenv("KAFKA_SASL_PASSWORD", "")

	for _, security := range [][]KafkaSecurity{nil, {{}}, {{
		Environment: "local",
	}}} {
		if _, err := NewProducer([]string{"localhost:9092"}, security...); err == nil {
			t.Fatalf("production Kafka client без TLS должен быть отклонён: %#v", security)
		}
	}
}

//nolint:paralleltest // t.Setenv меняет окружение всего процесса
func TestKafkaClientOptionsShareProducerSecurity(t *testing.T) {
	t.Setenv("ENV", "production")
	t.Setenv("KAFKA_TLS_ENABLED", "")
	t.Setenv("KAFKA_TLS_CA_FILE", "")
	t.Setenv("KAFKA_TLS_CERT_FILE", "")
	t.Setenv("KAFKA_TLS_KEY_FILE", "")
	t.Setenv("KAFKA_TLS_SERVER_NAME", "")
	t.Setenv("KAFKA_SASL_MECHANISM", "")
	t.Setenv("KAFKA_SASL_USERNAME", "")
	t.Setenv("KAFKA_SASL_PASSWORD", "")

	if _, err := KafkaClientOptions(); err == nil {
		t.Fatal("production Kafka client options без TLS должны быть отклонены")
	}

	t.Setenv("ENV", "staging")
	opts, err := KafkaClientOptions()
	if err != nil {
		t.Fatal(err)
	}
	if len(opts) != 0 {
		t.Fatal("plaintext staging options должны оставаться пустыми")
	}
}

func TestKafkaRejectsMalformedCertificatesAndAppDowngrade(t *testing.T) {
	t.Parallel()

	file := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(file, []byte("not a certificate"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, security := range []KafkaSecurity{{
		TLS:    true,
		CAFile: file,
	}, {
		TLS:      true,
		CertFile: file,
		KeyFile:  file,
	}} {
		if _, err := KafkaClientOptions(security); err == nil {
			t.Fatal("malformed certificate accepted")
		}
	}
	app := newTestApp(t, func(o *Options) {
		o.Environment = "production"
		o.KafkaBrokers = []string{"localhost:1"}
		o.KafkaSecurity.Environment = "local"
	})
	if _, err := app.NewProducer(); err == nil {
		t.Fatal("app environment overridden")
	}
}
