package connector

// TodusConfig contiene las opciones de configuración específicas de la red ToDus.
type TodusConfig struct {
	SidecarURL string `yaml:"sidecar_url"`
	// Plantilla Go para el displayname de los usuarios de ToDus en Matrix.
	// Variables: .Phone/.UserID, .Name, .FullName, .Deleted.
	// Vacio = solo el nombre (o el telefono si no hay nombre).
	DisplaynameTemplate string `yaml:"displayname_template"`
}

func NewTodusConfig() *TodusConfig {
	return &TodusConfig{
		SidecarURL: "http://127.0.0.1:8765",
	}
}
