package connector

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// ghostMXIDFormatter permite obtener el MXID de un ghost desde el conector
// Matrix. FormatGhostMXID no forma parte de la interfaz bridgev2.MatrixConnector,
// así que se usa una aserción de tipo.
type ghostMXIDFormatter interface {
	FormatGhostMXID(networkid.UserID) id.UserID
}

func (nc *MyNetworkClient) ghostMXID(user networkid.UserID) id.UserID {
	if f, ok := nc.bridge.Matrix.(ghostMXIDFormatter); ok {
		return f.FormatGhostMXID(user)
	}
	return ""
}

// isPhoneNumber comprueba que una cadena sea un teléfono (solo dígitos).
// Evita confundir el id hex de un grupo con un usuario al procesar acuses.
func isPhoneNumber(s string) bool {
	if len(s) < 5 {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// receiptSeen evita reenviar el mismo MSS cuando el servidor repite acuses
// (ToDus reenvía el mismo `rd` decenas de veces con distinto id externo).
// deliveredSeen acumula, por mensaje, los ghosts a los que ya se marcó entregado.
var (
	receiptSeenMu  sync.Mutex
	receiptSeen    = map[string]time.Time{}
	receiptSeenTTL = 15 * time.Minute

	deliveredMu   sync.Mutex
	deliveredSeen = map[string]map[id.UserID]struct{}{}
)

func shouldProcessReceipt(key string) bool {
	now := time.Now()
	receiptSeenMu.Lock()
	defer receiptSeenMu.Unlock()
	if last, ok := receiptSeen[key]; ok && now.Sub(last) < receiptSeenTTL {
		return false
	}
	receiptSeen[key] = now
	if len(receiptSeen) > 5000 {
		cutoff := now.Add(-receiptSeenTTL)
		for k, ts := range receiptSeen {
			if ts.Before(cutoff) {
				delete(receiptSeen, k)
			}
		}
	}
	return true
}

// accumulatedDelivered añade el ghost recién confirmado al conjunto del mensaje
// y devuelve la lista completa. Cada MSS lleva así todos los miembros que ya
// recibieron/leyeron el mensaje, no solo el último.
func accumulatedDelivered(key string, add []id.UserID) []id.UserID {
	deliveredMu.Lock()
	defer deliveredMu.Unlock()
	set, ok := deliveredSeen[key]
	if !ok {
		set = map[id.UserID]struct{}{}
		deliveredSeen[key] = set
		if len(deliveredSeen) > 5000 {
			for k := range deliveredSeen {
				if k != key {
					delete(deliveredSeen, k)
					break
				}
			}
		}
	}
	for _, u := range add {
		set[u] = struct{}{}
	}
	out := make([]id.UserID, 0, len(set))
	for u := range set {
		out = append(out, u)
	}
	return out
}

// processReceipts marca como entregados/leídos los mensajes que ToDus confirma.
//
// bridgev2 solo enruta los receipts de entrega en portales DM
// (handleRemoteDeliveryReceipt exige RoomTypeDM), así que aquí se llama
// directamente a SendMessageStatus, que funciona igual en DMs, grupos y canales.
func (nc *MyNetworkClient) processReceipts(recs []TodusReceipt) {
	if nc.bridge == nil || nc.login == nil || len(recs) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, r := range recs {
		if !shouldProcessReceipt(r.ID + "|" + r.Type + "|" + r.From) {
			continue
		}
		nc.processReceipt(ctx, r)
	}
}

func (nc *MyNetworkClient) processReceipt(ctx context.Context, r TodusReceipt) {
	msgID := strings.TrimSpace(r.ID)
	if msgID == "" {
		return
	}

	// El puente guarda los IDs de mensajes como "todus-<id de ToDus>".
	target := networkid.MessageID("todus-" + msgID)
	parts, err := nc.bridge.DB.Message.GetAllPartsByID(ctx, nc.login.ID, target)
	if err != nil {
		nc.log.Warn().Err(err).Str("todus_msg_id", msgID).Msg("receipt: no se pudo buscar el mensaje")
		return
	}
	if len(parts) == 0 {
		nc.log.Debug().Str("todus_msg_id", msgID).Msg("receipt: mensaje aún no está en la BD")
		return
	}

	var deliveredTo []id.UserID
	from := normalizePhone(r.From)
	if isPhoneNumber(from) {
		if ghost := nc.ghostMXID(networkid.UserID(from)); ghost != "" {
			deliveredTo = append(deliveredTo, ghost)
		}
	}

	for _, part := range parts {
		portal, err := nc.bridge.GetPortalByKey(ctx, part.Room)
		if err != nil || portal == nil || portal.MXID == "" {
			nc.log.Warn().Err(err).Str("portal", string(part.Room.ID)).
				Msg("receipt: portal no encontrado")
			continue
		}
		// bridgev2 no acumula DeliveredTo en los MSS: cada evento lleva solo lo
		// que se le pasa. En grupos con muchos miembros eso haría que Beeper
		// "perdiera" los acuses anteriores, así que acumulamos por mensaje.
		all := accumulatedDelivered(string(part.Room.ID)+"|"+string(part.MXID), deliveredTo)
		// SendMessageStatus lanza un goroutine: el contexto debe sobrevivir a
		// esta función. Por eso se usa el contexto del puente, no uno con
		// cancelación diferida.
		nc.bridge.Matrix.SendMessageStatus(nc.bridge.BackgroundCtx, &bridgev2.MessageStatus{
			Status:      event.MessageStatusSuccess,
			DeliveredTo: all,
		}, &bridgev2.MessageStatusEventInfo{
			RoomID:                      portal.MXID,
			SourceEventID:               part.MXID,
			Sender:                      part.SenderMXID,
			IsSourceEventDoublePuppeted: part.IsDoublePuppeted,
		})
		nc.log.Info().
			Str("todus_msg_id", msgID).
			Str("event_id", string(part.MXID)).
			Str("portal", string(part.Room.ID)).
			Str("receipt_type", r.Type).
			Str("from", from).
			Int("delivered_to", len(all)).
			Msg("receipt procesado")

		// Semántica real de ToDus (verificada empíricamente): el servidor
		// tiene invertidos los elementos respecto a lo asumido —
		//   <rd> = ENTREGADO (la app oficial lo manda al recibir)
		//   <dd> = LEÍDO (la app oficial lo manda al abrir el chat)
		// Por eso el sidecar clasifica rd->"read" y dd->"delivered":
		// el tick azul en Beeper se manda con los "delivered" (dd).
		if r.Type == "delivered" && len(all) > 0 {
			if mc, ok := nc.bridge.Matrix.(*matrix.Connector); ok {
				intent := mc.AS.Intent(all[0])
				if intent != nil && intent.Client != nil {
					if err := intent.SendReceipt(ctx, portal.MXID, part.MXID,
						event.ReceiptTypeRead, struct{}{}); err != nil {
						nc.log.Warn().Err(err).
							Str("todus_msg_id", msgID).
							Str("ghost", string(all[0])).
							Msg("receipt: no se pudo mandar el read receipt del ghost")
					} else {
						nc.log.Info().
							Str("todus_msg_id", msgID).
							Str("ghost", string(all[0])).
							Msg("read receipt del ghost enviado (dd)")
					}
				}
			}
		}
	}
}

// processDeletions convierte las eliminaciones de ToDus en eventos Matrix.
// Para cada eliminación, busca el mensaje por su ID "todus-<id>" en la base
// de datos y encola un MessageRemove referenciando el evento Matrix original.
func (nc *MyNetworkClient) processDeletions(deles []TodusDeletion) {
	if nc.bridge == nil || nc.login == nil || len(deles) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, d := range deles {
		msgID := strings.TrimSpace(d.ID)
		if msgID == "" {
			continue
		}
		target := networkid.MessageID("todus-" + msgID)
		parts, err := nc.bridge.DB.Message.GetAllPartsByID(ctx, nc.login.ID, target)
		if err != nil {
			nc.log.Warn().Err(err).Str("todus_msg_id", msgID).Msg("deletion: no se pudo buscar el mensaje")
			continue
		}
		if len(parts) == 0 {
			nc.log.Debug().Str("todus_msg_id", msgID).Msg("deletion: mensaje aún no está en la BD")
			continue
		}
		part := parts[0]
		portal, err := nc.bridge.GetPortalByKey(ctx, part.Room)
		if err != nil || portal == nil || portal.MXID == "" {
			nc.log.Warn().Err(err).Str("portal", string(part.Room.ID)).Msg("deletion: portal no encontrado")
			continue
		}
		senderPhone := normalizePhone(string(part.SenderID))
		isFromMe := senderPhone == normalizePhone(nc.phone)
		nc.log.Info().
			Str("todus_msg_id", msgID).
			Str("portal", string(part.Room.ID)).
			Str("sender", senderPhone).
			Bool("from_me", isFromMe).
			Msg("deletion: encolando MessageRemove")
		nc.bridge.QueueRemoteEvent(nc.login, &simplevent.MessageRemove{
			EventMeta: simplevent.EventMeta{
				Type:      bridgev2.RemoteEventMessageRemove,
				PortalKey: networkid.PortalKey{ID: part.Room.ID, Receiver: nc.login.ID},
				Sender: bridgev2.EventSender{
					Sender:   networkid.UserID(senderPhone),
					IsFromMe: isFromMe,
				},
			},
			TargetMessage: target,
		})
	}
}

// HandleMatrixTyping maneja los eventos de escritura (m.typing) desde Matrix
// y los reenvía a ToDus.
func (nc *MyNetworkClient) HandleMatrixTyping(ctx context.Context, msg *bridgev2.MatrixTyping) error {
	if msg == nil || msg.Portal == nil {
		return nil
	}

	// Solo procesar DMs y grupos, no canales (canales son solo lectura)
	remoteID := string(msg.Portal.ID)
	if strings.HasPrefix(remoteID, "channel:") {
		return nil
	}

	// Extraer el teléfono/ID remoto del portal
	remote := strings.TrimPrefix(remoteID, "group:")
	remote = strings.TrimPrefix(remote, "dm:")

	// Si no es un DM o grupo válido, ignorar
	// msg.Portal.ID es networkid.PortalID, convertimos a string para comparar
	remoteIDstr := string(msg.Portal.ID)
	if remote == "" || remote != remoteIDstr {
		return nil
	}

	// Enviar estado de escritura a ToDus
	typingType := "text"
	// msg.Type es bridgev2.TypingType (int), TypingTypeText es el único constante nombrada
	// Asumimos voz si el tipo es diferente a texto
	if msg.Type != bridgev2.TypingTypeText {
		typingType = "voice"
	}

	if err := nc.todus.SendTyping(ctx, remote, msg.IsTyping, typingType); err != nil {
		nc.log.Warn().Err(err).
			Str("remote", remote).
			Bool("is_typing", msg.IsTyping).
			Str("typing_type", typingType).
			Msg("no se pudo enviar estado de escritura a ToDus")
	} else {
		nc.log.Debug().
			Str("remote", remote).
			Bool("is_typing", msg.IsTyping).
			Str("typing_type", typingType).
			Msg("estado de escritura enviado a ToDus")
	}
	return nil
}

// HandleMatrixEdit edita un mensaje previamente enviado a ToDus cuando el usuario
// lo edita en Matrix. Busca el mensaje original en la base de datos y reenvía el
// cuerpo actualizado al sidecar para que actualice el mensaje en ToDus.
func (nc *MyNetworkClient) HandleMatrixEdit(ctx context.Context, msg *bridgev2.MatrixEdit) error {
	if msg == nil || msg.EditTarget == nil || nc.todus == nil {
		return nil
	}
	todusID := strings.TrimPrefix(string(msg.EditTarget.ID), "todus-")
	if todusID == "" {
		return fmt.Errorf("no se pudo extraer el ID de ToDus del mensaje %s", msg.EditTarget.ID)
	}
	portalID := string(msg.Portal.ID)
	isGroup := strings.HasPrefix(portalID, groupPortalPrefix)
	isChannel := strings.HasPrefix(portalID, channelPortalPrefix)

	nc.log.Info().
		Str("todus_msg_id", todusID).
		Str("portal", portalID).
		Bool("group", isGroup).
		Msg("edición desde Matrix, reenviando a ToDus")

	var err error
	newBody := msg.Content.Body
	switch {
	case isGroup:
		groupID := strings.TrimPrefix(portalID, groupPortalPrefix)
		err = nc.todus.EditGroupMessage(ctx, groupID, todusID, newBody)
	case isChannel:
		// Los canales no soportan edición individual por ahora.
		nc.log.Warn().Str("channel_id", todusID).Msg("edición en canal: no soportado")
		return nil
	default:
		err = nc.todus.EditMessage(ctx, portalID, todusID, newBody)
	}
	if err != nil {
		nc.log.Warn().Err(err).Str("todus_msg_id", todusID).Msg("falló la edición en ToDus")
		return fmt.Errorf("edit to todus: %w", err)
	}
	nc.log.Info().Str("todus_msg_id", todusID).Msg("mensaje editado en ToDus")
	return nil
}

// HandleMatrixReadReceipt reenvía a ToDus las lecturas reales del usuario de
// Beeper en salas DM. Semántica ToDus: marcar como leído = <dd> (elemento
// invertido). Se ignoran las lecturas implícitas y las de mensajes propios
// (hungryserv marca leído la sala al enviar), para no generar azules falsos.
func (nc *MyNetworkClient) HandleMatrixReadReceipt(ctx context.Context, msg *bridgev2.MatrixReadReceipt) error {
	if msg == nil || msg.Portal == nil || msg.ExactMessage == nil || msg.Implicit {
		return nil
	}
	if msg.Portal.RoomType != database.RoomTypeDM {
		return nil // solo reenviamos lecturas de DMs
	}
	parts, err := nc.bridge.DB.Message.GetAllPartsByID(ctx, nc.login.ID, msg.ExactMessage.ID)
	if err != nil {
		nc.log.Warn().Err(err).Str("message_id", string(msg.ExactMessage.ID)).
			Msg("read receipt: no se pudo buscar el mensaje")
		return nil
	}
	var part *database.Message
	for _, p := range parts {
		if p.MXID == msg.EventID {
			part = p
			break
		}
	}
	if part == nil && len(parts) > 0 {
		part = parts[0]
	}
	if part == nil {
		return nil
	}
	// Lectura del propio mensaje (hungryserv auto-marca la sala como leída
	// hasta tu propio mensaje al enviar): ignorar.
	if part.SenderMXID == nc.login.UserMXID {
		return nil
	}
	todusID := strings.TrimPrefix(string(msg.ExactMessage.ID), "todus-")
	if todusID == "" {
		return nil
	}
	if !shouldProcessReceipt("fw|" + todusID) {
		return nil // ya reenviado recientemente
	}
	remote := string(msg.Portal.ID)
	if err := nc.todus.SendReadReceipt(ctx, remote, todusID); err != nil {
		nc.log.Warn().Err(err).
			Str("todus_msg_id", todusID).
			Str("portal", remote).
			Msg("no se pudo reenviar la lectura a ToDus")
	} else {
		nc.log.Info().
			Str("todus_msg_id", todusID).
			Str("portal", remote).
			Msg("lectura reenviada a ToDus (dd)")
	}
	return nil
}

// processTyping procesa los eventos de escritura que llegan desde ToDus.
func (nc *MyNetworkClient) processTyping(typings []TodusTyping) {
	ctx := context.Background()
	for _, t := range typings {
		if t.From == "" {
			continue
		}
		// Determinar el portal (DM o grupo)
		var portalKey networkid.PortalKey
		if t.To != "" && strings.HasPrefix(t.To, "g-") {
			portalKey = networkid.PortalKey{ID: networkid.PortalID("group:" + strings.TrimPrefix(t.To, "g-"))}
		} else {
			portalKey = networkid.PortalKey{ID: networkid.PortalID(normalizePhone(t.From)), Receiver: nc.login.ID}
		}

		portal, err := nc.bridge.GetPortalByKey(ctx, portalKey)
		if err != nil || portal == nil {
			continue
		}

		// Evento de escritura para Matrix
		typingType := bridgev2.TypingTypeText
		if t.Type == "voice" {
			typingType = bridgev2.TypingType(1)
		}

		senderID := networkid.UserID(normalizePhone(t.From))

		// Timeout > 0 significa "escribiendo", 0 o negativo significa "dejó de escribir"
		var timeout time.Duration
		if t.IsTyping {
			timeout = 30 * time.Second // Duración típica del estado "escribiendo"
		} else {
			timeout = 0
		}

		nc.bridge.QueueRemoteEvent(nc.login, &simplevent.Typing{
			EventMeta: simplevent.EventMeta{
				Type:       bridgev2.RemoteEventTyping,
				LogContext: func(c zerolog.Context) zerolog.Context { return c },
				PortalKey:  portalKey,
				Sender: bridgev2.EventSender{
					IsFromMe:    t.From == nc.phone,
					SenderLogin: networkid.UserLoginID(t.From),
					Sender:      senderID,
				},
				Timestamp: time.Now(),
			},
			Timeout: timeout,
			Type:    typingType,
		})
	}
}
