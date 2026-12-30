package controllers

import (
	"encoding/hex"
	"strings"
	"time"

	"ehang.io/nps/lib/crypt"
	"github.com/astaxie/beego"
)

type AuthController struct {
	beego.Controller
}

// A missing or blank key disables API authentication and key retrieval.
func configuredAuthKey() string {
	key := beego.AppConfig.String("auth_key")
	if strings.TrimSpace(key) == "" {
		return ""
	}
	return key
}

func (s *AuthController) GetAuthKey() {
	m := make(map[string]interface{})
	defer func() {
		s.Data["json"] = m
		s.ServeJSON()
	}()
	key := configuredAuthKey()
	cryptKey := beego.AppConfig.String("auth_crypt_key")
	if key == "" || len(cryptKey) != 16 || strings.TrimSpace(cryptKey) == "" {
		m["status"] = 0
		return
	} else {
		b, err := crypt.AesEncrypt([]byte(key), []byte(cryptKey))
		if err != nil {
			m["status"] = 0
			return
		}
		m["status"] = 1
		m["crypt_auth_key"] = hex.EncodeToString(b)
		m["crypt_type"] = "aes cbc"
		return
	}
}

func (s *AuthController) GetTime() {
	m := make(map[string]interface{})
	m["time"] = time.Now().Unix()
	s.Data["json"] = m
	s.ServeJSON()
}
