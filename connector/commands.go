package connector

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

// Prefijos de los IDs de portal que no son DMs.
const (
	groupPortalPrefix   = "group:"
	channelPortalPrefix = "channel:"
)

// Commands registers all ToDus bridge commands.
// Only commands that are actually supported/usable by the ToDus bridge are included.
// - relay: split into relay-on/relay-off and relay-message for clarity
// - contacts, groups, channels, presence: list respective ToDus resources
// - resync: re-establishes the ToDus session for offline messages
func (c *MyConnector) registerCommands() {
	proc, ok := c.bridge.Commands.(*commands.Processor)
	if !ok {
		c.log.Error().Msg("El procesador de comandos no es *commands.Processor; no se registran comandos")
		return
	}
	proc.AddHandlers(
		&commands.FullHandler{
			Func: fnTodusRoot,
			Name: "unknown-command",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Muestra los comandos del puente de ToDus",
			},
		},
		&commands.FullHandler{
			Func:    fnTodusContacts,
			Name:    "contacts",
			Aliases: []string{"contactos"},
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Lista tus contactos de ToDus y su presencia",
			},
		},
		&commands.FullHandler{
			Func:    fnTodusGroups,
			Name:    "groups",
			Aliases: []string{"grupos"},
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Lista tus grupos de ToDus",
			},
		},
		&commands.FullHandler{
			Func:    fnTodusChannels,
			Name:    "channels",
			Aliases: []string{"canales"},
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Lista los canales de ToDus a los que estás suscrito",
			},
		},
		&commands.FullHandler{
			Func:    fnTodusPresence,
			Name:    "presence",
			Aliases: []string{"estados"},
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Muestra la presencia observada de tus contactos",
			},
		},
		&commands.FullHandler{
			Func:    fnTodusResync,
			Name:    "resync",
			Aliases: []string{"offline", "sincronizar"},
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Vuelve a conectar la sesión de ToDus para traer los mensajes offline",
			},
		},
		// Relay commands: two separate handlers for clarity
		&commands.FullHandler{
			Func:    fnTodusRelayOn,
			Name:    "relay-on",
			Aliases: []string{"relay on"},
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Activa el relay de mensajes directos en esta sala",
			},
		},
		&commands.FullHandler{
			Func:    fnTodusRelayOff,
			Name:    "relay-off",
			Aliases: []string{"relay off"},
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Desactiva el relay de mensajes directos en esta sala",
			},
		},
		&commands.FullHandler{
			Func:    fnTodusRelayMessage,
			Name:    "relay-message",
			Aliases: []string{"dm", "mensaje-directo"},
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Envía un mensaje directo a un teléfono de ToDus desde esta sala",
				Args:    "<teléfono> <mensaje>",
			},
		},
		// Override framework's generic relay command with our version
		&commands.FullHandler{
			Func:    fnTodusRelay,
			Name:    "relay",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Control del relay en esta sala o envío de mensajes directos",
				Args:    "[on|off|<teléfono> <mensaje>]",
			},
		},
		// Override framework's generic filter command (not supported in ToDus)
		&commands.FullHandler{
			Func:    fnTodusFilter,
			Name:    "filter",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionChats,
				Description: "Filtro de creación de portales (no soportado en ToDus)",
				Args:    "<allow/deny> <chat ID> [receiver]",
			},
		},
	)
	c.log.Info().Msg("Comandos de ToDus registrados")
}

// fnTodusRoot responde al prefijo a secas (!todus sin comando): el
// procesador de bridgev2 traduce un comando vacio a "unknown-command".
func fnTodusRoot(ce *commands.Event) {
	ce.Reply("**Puente de ToDus** — comandos disponibles:\n" +
		"- `$cmdprefix contacts` (`contactos`) — contactos con nombre y presencia\n" +
		"- `$cmdprefix groups` (`grupos`) — grupos de ToDus\n" +
		"- `$cmdprefix channels` (`canales`) — canales a los que estas suscrito\n" +
		"- `$cmdprefix presence` (`estados`) — presencia observada\n" +
		"- `$cmdprefix resync` (`offline`) — reconectar la sesion y traer mensajes offline\n" +
		"- `$cmdprefix relay on` — activar relay en esta sala\n" +
		"- `$cmdprefix relay off` — desactivar relay en esta sala\n" +
		"- `$cmdprefix relay-message <teléfono> <mensaje>` — enviar mensaje directo por ToDus\n" +
		"Usa `$cmdprefix help <comando>` para el detalle de cada uno.")
}

// todusClientForEvent busca el login de ToDus asociado a la sala del comando.
func todusClientForEvent(ce *commands.Event) (*MyNetworkClient, *bridgev2.UserLogin, error) {
	if ce.User == nil {
		return nil, nil, fmt.Errorf("no se pudo identificar al usuario")
	}
	receiver := networkid.UserLoginID("")
	if ce.Portal != nil {
		receiver = ce.Portal.Receiver
	}
	var first *MyNetworkClient
	for _, login := range ce.User.GetUserLogins() {
		nc, ok := login.Client.(*MyNetworkClient)
		if !ok {
			continue
		}
		if receiver != "" && login.ID == receiver {
			return nc, login, nil
		}
		if first == nil {
			first = nc
		}
	}
	if first != nil {
		return first, first.login, nil
	}
	return nil, nil, fmt.Errorf("no hay ninguna cuenta de ToDus vinculada. Usa `login` para conectar una")
}

// dmPhones devuelve los teléfonos de los portales DM de este login.
func (nc *MyNetworkClient) dmPhones(ctx context.Context) []string {
	portals, err := nc.bridge.GetAllPortals(ctx)
	if err != nil {
		nc.log.Warn().Err(err).Msg("No se pudieron listar los portales")
		return nil
	}
	seen := map[string]bool{}
	out := make([]string, 0, len(portals))
	for _, p := range portals {
		if p.Receiver != "" && p.Receiver != nc.login.ID {
			continue
		}
		id := string(p.ID)
		if strings.HasPrefix(id, groupPortalPrefix) || strings.HasPrefix(id, channelPortalPrefix) || id == "welcome-room" {
			continue
		}
		phone := normalizePhone(id)
		if !isDigits(phone) || seen[phone] {
			continue
		}
		seen[phone] = true
		out = append(out, phone)
	}
	sort.Strings(out)
	return out
}

// linkedPortalIDs devuelve los IDs remotos ya enlazados con un prefijo.
func (nc *MyNetworkClient) linkedPortalIDs(ctx context.Context, prefix string) map[string]bool {
	out := map[string]bool{}
	portals, err := nc.bridge.GetAllPortals(ctx)
	if err != nil {
		return out
	}
	for _, p := range portals {
		if p.Receiver != "" && p.Receiver != nc.login.ID {
			continue
		}
		id := string(p.ID)
		if strings.HasPrefix(id, prefix) {
			out[strings.TrimPrefix(id, prefix)] = true
		}
	}
	return out
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func presenceLabel(c TodusContact) string {
	switch strings.ToLower(strings.TrimSpace(c.Show)) {
	case "chat":
		return "disponible"
	case "away":
		return "ausente"
	case "dnd":
		return "no molestar"
	case "xa":
		return "inactivo"
	}
	if c.Status != "" && !strings.EqualFold(c.Status, "offline") {
		return c.Status
	}
	if c.Priority != "" && c.Priority != "0" {
		return "en línea"
	}
	return "desconectado"
}

func truncate(s string, n int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-1]) + "…"
}

// fnTodusContacts responde a !todus contactos
func fnTodusContacts(ce *commands.Event) {
	nc, _, err := todusClientForEvent(ce)
	if err != nil {
		ce.Reply("%s", err)
		return
	}
	contacts, err := nc.todus.Contacts(ce.Ctx, nc.dmPhones(ce.Ctx))
	if err != nil {
		ce.Reply("No se pudo obtener la lista de contactos: %v", err)
		return
	}
	if len(contacts) == 0 {
		ce.Reply("No hay contactos de ToDus todavía. Abre un chat o espera a recibir un mensaje.")
		return
	}
	sort.Slice(contacts, func(i, j int) bool { return contacts[i].Phone < contacts[j].Phone })

	var b strings.Builder
	fmt.Fprintf(&b, "**Contactos de ToDus (%d)**\n", len(contacts))
	for _, ct := range contacts {
		name := ct.Name
		if name == "" {
			name = "(sin nombre)"
		}
		fmt.Fprintf(&b, "- **%s** — `%s` · %s", name, ct.Phone, presenceLabel(ct))
		if ct.Status != "" && !strings.EqualFold(ct.Status, presenceLabel(ct)) {
			fmt.Fprintf(&b, " · %s", ct.Status)
		}
		if ct.Priority != "" && ct.Priority != "0" {
			fmt.Fprintf(&b, " · prioridad %s", ct.Priority)
		}
		b.WriteString("\n")
	}
	ce.Reply(strings.TrimRight(b.String(), "\n"))
}

// fnTodusPresence responde a !todus presencia / !todus estados
func fnTodusPresence(ce *commands.Event) {
	nc, _, err := todusClientForEvent(ce)
	if err != nil {
		ce.Reply("%s", err)
		return
	}
	contacts, err := nc.todus.Contacts(ce.Ctx, nc.dmPhones(ce.Ctx))
	if err != nil {
		ce.Reply("No se pudo consultar la presencia: %v", err)
		return
	}
	withData := make([]TodusContact, 0, len(contacts))
	for _, ct := range contacts {
		if ct.Show != "" || ct.Status != "" || (ct.Priority != "" && ct.Priority != "0") {
			withData = append(withData, ct)
		}
	}
	if len(withData) == 0 {
		ce.Reply("Todavía no se ha observado presencia de ningún contacto (%d conocidos).", len(contacts))
		return
	}
	sort.Slice(withData, func(i, j int) bool { return withData[i].Phone < withData[j].Phone })

	var b strings.Builder
	fmt.Fprintf(&b, "**Presencia de contactos (%d/%d)**\n", len(withData), len(contacts))
	for _, ct := range withData {
		fmt.Fprintf(&b, "- `%s` — %s", ct.Phone, presenceLabel(ct))
		if ct.Status != "" && !strings.EqualFold(ct.Status, presenceLabel(ct)) {
			fmt.Fprintf(&b, " · %s", ct.Status)
		}
		if ct.Priority != "" && ct.Priority != "0" {
			fmt.Fprintf(&b, " · prioridad %s", ct.Priority)
		}
		b.WriteString("\n")
	}
	ce.Reply(strings.TrimRight(b.String(), "\n"))
}

// fnTodusResync responde a !todus resync / !todus offline / !todus sincronizar
func fnTodusResync(ce *commands.Event) {
	nc, _, err := todusClientForEvent(ce)
	if err != nil {
		ce.Reply("%s", err)
		return
	}
	ce.Reply("Reconectando la sesión de ToDus para traer los mensajes offline…")
	ctx, cancel := context.WithTimeout(ce.Ctx, 30*time.Second)
	defer cancel()
	if err := nc.todus.Resync(ctx); err != nil {
		ce.Reply("Falló la resincronización: %v", err)
		return
	}
	ce.Reply("Sesión de ToDus reiniciada. Los mensajes offline llegarán en unos segundos.")
}

// fnTodusGroups responde a !todus groups / !todus grupos
func fnTodusGroups(ce *commands.Event) {
	nc, _, err := todusClientForEvent(ce)
	if err != nil {
		ce.Reply("%s", err)
		return
	}
	groups, err := nc.todus.Groups(ce.Ctx)
	if err != nil {
		ce.Reply("No se pudieron obtener los grupos: %v", err)
		return
	}
	if len(groups) == 0 {
		ce.Reply("No perteneces a ningún grupo de ToDus.")
		return
	}
	sort.Slice(groups, func(i, j int) bool {
		return strings.ToLower(groups[i].Name) < strings.ToLower(groups[j].Name)
	})
	linked := nc.linkedPortalIDs(ce.Ctx, groupPortalPrefix)

	var b strings.Builder
	fmt.Fprintf(&b, "**Grupos de ToDus (%d)**\n", len(groups))
	for _, g := range groups {
		name := g.Name
		if name == "" {
			// El listado de grupos no trae nombres: se piden de a uno
			// (el sidecar cachea cada respuesta 10 minutos).
			if info, err := nc.todus.GroupInfo(ce.Ctx, g.ID); err == nil && info != nil && info.Name != "" {
				name = info.Name
			}
		}
		if name == "" {
			name = "(sin nombre)"
		}
		fmt.Fprintf(&b, "- **%s** — `%s`", name, g.ID)
		if g.Members != "" {
			fmt.Fprintf(&b, " · %s miembros", g.Members)
		}
		if g.Role != "" {
			fmt.Fprintf(&b, " · %s", g.Role)
		}
		if linked[g.ID] {
			b.WriteString(" · ya enlazado")
		}
		b.WriteString("\n")
		if g.Subject != "" {
			fmt.Fprintf(&b, "  _%s_\n", truncate(g.Subject, 140))
		}
	}
	ce.Reply(strings.TrimRight(b.String(), "\n"))
}

// fnTodusChannels responde a !todus channels / !todus canales
func fnTodusChannels(ce *commands.Event) {
	nc, _, err := todusClientForEvent(ce)
	if err != nil {
		ce.Reply("%s", err)
		return
	}
	channels, err := nc.todus.Channels(ce.Ctx)
	if err != nil {
		ce.Reply("No se pudieron obtener los canales: %v", err)
		return
	}
	if len(channels) == 0 {
		ce.Reply("No estás suscrito a ningún canal de ToDus.")
		return
	}
	linked := nc.linkedPortalIDs(ce.Ctx, channelPortalPrefix)

	var b strings.Builder
	fmt.Fprintf(&b, "**Canales de ToDus (%d)**\n", len(channels))
	for _, ch := range channels {
		name := ch.Name
		if name == "" {
			// El sidecar cachea la info de cada canal 10 minutos.
			if info, err := nc.todus.ChannelInfo(ce.Ctx, ch.ID, ""); err == nil && info != nil && info.Name != "" {
				name = info.Name
			}
		}
		if name == "" {
			name = "(nombre no disponible)"
		}
		fmt.Fprintf(&b, "- **%s** — `%s`", name, ch.ID)
		if ch.Link != "" {
			fmt.Fprintf(&b, " · %s", ch.Link)
		}
		if linked[ch.ID] {
			b.WriteString(" · ya enlazado")
		}
		b.WriteString("\n")
	}
	b.WriteString("\n_Los canales son de solo lectura por ahora._")
	ce.Reply(strings.TrimRight(b.String(), "\n"))
}

// fnTodusRelayOn activa el relay en la sala actual.
func fnTodusRelayOn(ce *commands.Event) {
	_, login, err := todusClientForEvent(ce)
	if err != nil {
		ce.Reply("%s", err)
		return
	}
	if ce.Portal == nil {
		ce.Reply("El relay solo se puede activar dentro de una sala del puente.")
		return
	}
	if err := ce.Portal.SetRelay(ce.Ctx, login); err != nil {
		ce.Reply("No se pudo activar el relay: %v", err)
		return
	}
	ce.Reply("Relay activado con `%s`.", login.ID)
}

// fnTodusRelayOff desactiva el relay en la sala actual.
func fnTodusRelayOff(ce *commands.Event) {
	if ce.Portal == nil {
		ce.Reply("El relay solo se puede desactivar dentro de una sala del puente.")
		return
	}
	if err := ce.Portal.SetRelay(ce.Ctx, nil); err != nil {
		ce.Reply("No se pudo desactivar el relay: %v", err)
		return
	}
	ce.Reply("Relay desactivado en esta sala.")
}

// fnTodusRelayMessage envía un mensaje directo a un teléfono de ToDus.
func fnTodusRelayMessage(ce *commands.Event) {
	if len(ce.Args) < 2 {
		ce.Reply("Uso: `$cmdprefix relay-message <teléfono> <mensaje>`")
		return
	}

	phone := normalizePhone(ce.Args[0])
	if !isDigits(phone) || len(phone) < 7 {
		ce.Reply("Teléfono inválido: `%s`. Usa el número con o sin `+`.", ce.Args[0])
		return
	}

	body := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(ce.RawArgs), ce.Args[0]))
	if body == "" {
		ce.Reply("Uso: `$cmdprefix relay-message <teléfono> <mensaje>`")
		return
	}
	nc, _, err := todusClientForEvent(ce)
	if err != nil {
		ce.Reply("%s", err)
		return
	}
	msgID, err := nc.todus.SendMessage(ce.Ctx, phone, body, "")
	if err != nil {
		ce.Reply("No se pudo enviar el mensaje: %v", err)
		return
	}
	ce.Reply("Mensaje enviado a `%s` (id `%s`).", phone, msgID)
}

// fnTodusRelay sobrescribe el comando genérico del framework relay
func fnTodusRelay(ce *commands.Event) {
	if len(ce.Args) == 0 {
		// Sin argumentos: mostrar estado actual y ayuda
		fnTodusRoot(ce)
		return
	}
	
	firstArg := strings.ToLower(strings.TrimSpace(ce.Args[0]))
	if firstArg == "on" {
		fnTodusRelayOn(ce)
	} else if firstArg == "off" {
		fnTodusRelayOff(ce)
	} else if len(ce.Args) >= 2 {
		// Comando de mensaje directo: redirigir a relay-message
		fnTodusRelayMessage(ce)
	} else {
		ce.Reply("Uso: `$cmdprefix relay on` / `$cmdprefix relay off` / `$cmdprefix relay <teléfono> <mensaje>`")
	}
}

// fnTodusFilter sobrescribe el comando genérico del framework filter
func fnTodusFilter(ce *commands.Event) {
	ce.Reply("El comando `filter` no está soportado en el puente ToDus. La creación de portales es automática.")
}