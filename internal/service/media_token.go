package service

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// GenerateMediaToken generates a JWT token for CDN media access (HS256).
// Token intentionally contains only iat/exp; authorization is handled by the CDN/Worker.
func (svc *ChatService) GenerateMediaToken() (string, error) {
	secret := svc.cfg.Service.MediaAuthSecret
	if secret == "" {
		return "", fmt.Errorf("MEDIA_CDN_AUTH_SECRET not configured")
	}

	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"exp": time.Now().Add(6 * time.Hour).Unix(),
		"iat": time.Now().Unix(),
	})
	return token.SignedString([]byte(secret))
}

// GetCDNURL builds a CDN URL for a given S3 object key.
// If token is provided, it is appended as a query parameter.
func (svc *ChatService) GetCDNURL(s3Key string, token string) string {
	domain := strings.TrimSpace(svc.cfg.Service.MediaCDNDomain)
	if domain == "" {
		return ""
	}
	if !strings.HasPrefix(domain, "http") {
		domain = "https://" + domain
	}
	key := strings.TrimPrefix(s3Key, "/")
	fullURL := fmt.Sprintf("%s/%s", strings.TrimRight(domain, "/"), key)
	if token == "" {
		return fullURL
	}
	u, err := url.Parse(fullURL)
	if err != nil {
		return fullURL
	}
	q := u.Query()
	q.Set("token", token)
	u.RawQuery = q.Encode()
	return u.String()
}
