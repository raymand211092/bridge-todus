package connector

import (
	"bytes"
	"strings"
	"text/template"
)

// DisplaynameData son los datos disponibles en displayname_template.
// .Deleted existe por paridad con la plantilla de Telegram; en ToDus
// siempre es false (no hay marcador de cuenta eliminada).
type DisplaynameData struct {
	Phone    string
	UserID   string
	Name     string
	FullName string
	Deleted  bool
}

var (
	nameTmpl   *template.Template
	nameTplErr bool
	nameTplMsg string
)

func displaynameFallback(name, phone string) string {
	name = strings.TrimSpace(name)
	// Limpieza de prefijos comunes en alias de ToDus que el usuario prefiere no ver
	if len(name) > 1 && (strings.HasPrefix(name, "#") || strings.HasPrefix(name, "(")) {
		name = strings.Trim(name, "#()")
		name = strings.TrimSpace(name)
	}
	if name == "" || name == phone {
		return phone
	}
	return name
}

// initTemplate parsea la plantilla una sola vez por proceso.
func (c *MyConnector) initTemplate() {
	if nameTmpl != nil || nameTplErr {
		return
	}
	tpl := "{{ .FullName }}"
	if c.cfg != nil && c.cfg.DisplaynameTemplate != "" {
		tpl = c.cfg.DisplaynameTemplate
	}
	t, err := template.New("displayname").Parse(tpl)
	if err != nil {
		nameTplErr = true
		nameTplMsg = err.Error()
		c.log.Warn().Err(err).Str("template", tpl).
			Msg("displayname_template invalida; se usara el nombre sin formato")
		return
	}
	nameTmpl = t
}

// renderDisplayname aplica displayname_template (o el nombre plano por defecto).
func (c *MyConnector) renderDisplayname(data DisplaynameData) string {
	c.initTemplate()
	if nameTmpl == nil {
		if nameTplErr {
			c.log.Warn().Str("error", nameTplMsg).Msg("displayname_template invalida")
		}
		return data.FullName
	}
	var buf bytes.Buffer
	if err := nameTmpl.Execute(&buf, data); err != nil {
		return data.FullName
	}
	out := strings.TrimSpace(buf.String())
	if out == "" {
		return data.FullName
	}
	return out
}
