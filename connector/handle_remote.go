package connector

import (
	"context"
	"fmt"
	"html"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"net/http"
	"strings"
	"sync"
	"time"
)

// TypingState representa el estado de escritura de un usuario.
type TypingState struct {
	UserID    string
	Phone     string
	IsTyping  bool
	TypingType string
	ExpiresAt time.Time
}

// typingStates guarda el estado de escritura por portal/usuario para evitar spam.
var (
	typingStatesMu sync.Mutex
	typingStates   = map[string]*TypingState{}
)

// isTransientMediaError devuelve true si el error de descarga/subida de media
// es transitorio (5xx del servidor, connection reset, timeout, etc.) y merece
// un reintento automático sin avisar al usuario.
func isTransientMediaError(err error) bool {
	if err == nil {
		return false
	}
	// Errores de conexión / red
	if strings.Contains(err.Error(), "EOF") ||
		strings.Contains(err.Error(), "connection reset") ||
		strings.Contains(err.Error(), "connection refused") ||
		strings.Contains(err.Error(), "timed out") ||
		strings.Contains(err.Error(), "i/o timeout") {
		return true
	}
	// Errores 5xx del S3 o del sidecar
	if strings.Contains(err.Error(), "HTTP 502") ||
		strings.Contains(err.Error(), "HTTP 503") ||
		strings.Contains(err.Error(), "HTTP 504") ||
		strings.Contains(err.Error(), "Service Unavailable") ||
		strings.Contains(err.Error(), "media fallo") {
		return true
	}
	return false
}

// isMediaNotFoundError detecta el 404 permanente: el adjunto ya no existe en
// el S3 de ToDus (purgeado). No vale la pena reintentar; en lugar del aviso
// generico "An error occurred" se postea un texto legible con la caption.
func isMediaNotFoundError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "HTTP 404")
}

// remoteMedia extrae la URL, el nombre y el tipo de Matrix de un adjunto ToDus.
func remoteMedia(m TodusMessage) (string, string, event.MessageType) {
	switch {
	case m.VideoURL != "" || m.VideoName != "":
		url := m.VideoURL
		if url == "" {
			url = m.URL
		}
		name := m.VideoName
		if name == "" {
			name = "video.mp4"
		}
		return url, name, event.MsgVideo
	case m.VoiceURL != "":
		return m.VoiceURL, "nota-de-voz.ogg", event.CapMsgVoice
	case m.GifURL != "":
		return m.GifURL, "animacion.gif", event.MsgImage
	case m.StickerID != "":
		// Los stikers de ToDus no traen URL en la stanza (url=''). El puente
		// emite el evento m.sticker con los metadatos de BridgedSticker para
		// que el cliente pueda identificar el sticker. La imagen real requiere
		// resolver la CDN del pack (pendiente).
		return "", "", event.CapMsgSticker
	case m.URL != "":
		name := m.FileName
		if name == "" {
			name = "archivo"
		}
		if m.ImageWidth > 0 || m.ImageHeight > 0 || m.ImageThumbnail != "" ||
			strings.HasPrefix(strings.ToLower(name), "image") ||
			strings.HasSuffix(strings.ToLower(name), ".jpg") ||
			strings.HasSuffix(strings.ToLower(name), ".jpeg") ||
			strings.HasSuffix(strings.ToLower(name), ".png") ||
			strings.HasSuffix(strings.ToLower(name), ".webp") {
			return m.URL, name, event.MsgImage
		}
		return m.URL, name, event.MsgFile
	}
	return "", "", event.MsgText
}


var forwardNameCache = struct {
	sync.Mutex
	m map[string]string
}{m: make(map[string]string)}

// forwardOwnerLabel resuelve el nombre del dueno original de un reenvio
// (<resend uowner='...'>) via /contacts del sidecar (resuelve bots de
// profiles.json y alias de usuarios); cachea el resultado.
func (nc *MyNetworkClient) forwardOwnerLabel(ctx context.Context, owner string) string {
	o := strings.TrimSpace(owner)
	local := o
	if i := strings.Index(o, "@"); i > 0 {
		local = o[:i]
	}
	forwardNameCache.Lock()
	if name, ok := forwardNameCache.m[local]; ok {
		forwardNameCache.Unlock()
		return name
	}
	forwardNameCache.Unlock()
	name := local
	if contacts, err := nc.todus.Contacts(ctx, []string{local}); err == nil && len(contacts) > 0 && contacts[0].Name != "" {
		name = contacts[0].Name
	}
	forwardNameCache.Lock()
	forwardNameCache.m[local] = name
	forwardNameCache.Unlock()
	return name
}

// processIncomingMessage convierte un mensaje de ToDus en un evento de Matrix.
func (nc *MyNetworkClient) processIncomingMessage(m TodusMessage) {
	myPhone := normalizePhone(nc.phone)
	fromPhone := normalizePhone(extractPhone(m.From))
	toPhone := normalizePhone(extractPhone(m.To))

	mediaURL, _, _ := remoteMedia(m)
	if m.Body == "" && mediaURL == "" {
		nc.log.Debug().Str("type", m.Type).Msg("Mensaje sin body ni adjunto, ignorado")
		return
	}

	isGroup := m.IsGroup || m.GroupID != "" || strings.Contains(m.From, "@muclight.im.todus.cu")
	isChannel := m.IsChannel || m.ChannelID != "" || strings.Contains(m.From, "@ch")

	var (
		portalID    networkid.PortalID
		senderPhone string
		isFromMe    bool
	)

	if isGroup {
		// El id de grupo se usa EXACTAMENTE como llega (sin quitar guiones):
		// AutoLoadRemotes y SendGroupMessage usan el UUID crudo; si aquí se
		// "normaliza" (normalizePhone borra guiones), se crea un SEGUNDO portal
		// y los mensajes recibidos caen en una sala distinta a la de los
		// mensajes enviados.
		groupID := bareRemoteID(m.GroupID)
		if groupID == "" {
			groupID = bareRemoteID(groupIDFromJID(m.From))
		}
		if groupID == "" {
			nc.log.Warn().Str("from", m.From).Msg("Mensaje de grupo sin group_id, ignorado")
			return
		}
		senderPhone = normalizePhone(m.SenderPhone)
		if senderPhone == "" {
			senderPhone = normalizePhone(groupSenderFromJID(m.From))
		}
		if senderPhone == "" {
			senderPhone = fromPhone
		}
		isFromMe = senderPhone == myPhone
		portalID = networkid.PortalID(groupPortalPrefix + groupID)
	} else if isChannel {
		channelID := bareRemoteID(m.ChannelID)
		if channelID == "" {
			channelID = bareRemoteID(m.From)
		}
		if channelID == "" || channelID == "ch" {
			nc.log.Warn().Str("from", m.From).Msg("Mensaje de canal sin channel_id, ignorado")
			return
		}
		senderPhone = m.PubBy
		if senderPhone == "" {
			senderPhone = normalizePhone(m.SenderPhone)
		}
		if senderPhone == "" {
			senderPhone = normalizePhone(groupSenderFromJID(m.From))
		}
		if senderPhone == "" {
			senderPhone = fromPhone
		}
		isFromMe = senderPhone == myPhone
		if isFromMe {
			// Es publicacion propia: ya la entregamos por Matrix, no la reenviamos.
			nc.log.Debug().Str("channel_id", channelID).Str("pub_by", senderPhone).Msg("Publicacion propia descartada")
			return
		}
		portalID = networkid.PortalID(channelPortalPrefix + channelID)
	} else {
		if fromPhone == "" {
			nc.log.Warn().Str("from", m.From).Msg("No se pudo extraer teléfono del remitente, ignorando")
			return
		}
		otherPhone := fromPhone
		if fromPhone == myPhone {
			isFromMe = true
			otherPhone = toPhone
		}
		if otherPhone == "" || otherPhone == myPhone {
			otherPhone = myPhone
		}
		senderPhone = fromPhone
		portalID = networkid.PortalID(otherPhone)
	}

	if senderPhone == "" {
		senderPhone = myPhone
	}

	nc.log.Info().
		Str("from", fromPhone).
		Str("to", toPhone).
		Str("sender", senderPhone).
		Bool("group", isGroup).
		Bool("channel", isChannel).
		Bool("from_me", isFromMe).
		Str("portal_id", string(portalID)).
		Str("body", m.Body).
		Bool("offline", m.OfflineTS != "").
		Str("offline_ts", m.OfflineTS).
		Msg("Encolando mensaje para Matrix")

	var replyTo *networkid.MessageOptionalPartID
	if m.ReplyTo != "" {
		replyTo = &networkid.MessageOptionalPartID{
			MessageID: networkid.MessageID("todus-" + m.ReplyTo),
		}
	}

	// Hora original si el mensaje viene de la cola offline de ToDus.
	eventTS := offlineEventTimestamp(m)

	evt := &simplevent.Message[string]{
		EventMeta: simplevent.EventMeta{
			Type:      bridgev2.RemoteEventMessage,
			PortalKey: networkid.PortalKey{ID: portalID, Receiver: nc.login.ID},
			Sender: bridgev2.EventSender{
				Sender:   networkid.UserID(senderPhone),
				IsFromMe: isFromMe,
			},
			CreatePortal: true,
			Timestamp:    eventTS,
		},
		Data: m.Body,
		ID:   networkid.MessageID(fmt.Sprintf("todus-%s", m.ID)),
		ConvertMessageFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data string) (*bridgev2.ConvertedMessage, error) {
			// Fallback clasico de respuesta: bridgev2 manda solo la relacion
			// moderna (m.in_reply_to sin rel_type) y los clientes de
			// escritorio (Element Web/Desktop) no la renderizan. Con el
			// bloque <mx-reply> en el formatted_body si la muestran; Element X
			// lo ignora y usa la relacion.
			replyFallbackHTML := ""
			if replyTo != nil && m.ReplyBody != "" {
				if tm, err := portal.Bridge.DB.Message.GetFirstPartByID(ctx, portal.Receiver, replyTo.MessageID); err == nil && tm != nil {
					quoted := html.EscapeString(m.ReplyBody)
					if len(quoted) > 400 {
						quoted = quoted[:400] + "…"
					}
					author := html.EscapeString(string(tm.SenderMXID))
					replyFallbackHTML = fmt.Sprintf(
						"<mx-reply><blockquote><a href=\"https://matrix.to/#/%s\">%s</a><br>%s</blockquote></mx-reply>",
						author, author, quoted)
				}
			}
			forwardText := ""
			forwardHTML := ""
			if m.ForwardOwner != "" {
				fname := nc.forwardOwnerLabel(ctx, m.ForwardOwner)
				forwardText = "Reenviado de " + fname + "\n"
				forwardHTML = "<em>Reenviado de " + html.EscapeString(fname) + "</em><br>"
			}
						if replyTo != nil {
				nc.log.Debug().Str("reply_to", string(replyTo.MessageID)).
					Str("reply_body", m.ReplyBody).
					Bool("fallback", replyFallbackHTML != "").
					Msg("DBG reply conversion")
			}
			// Beeper Desktop no renderiza la relacion moderna ni el
			// <mx-reply> del formatted_body: incrustar la cita en el body
			// como bloque citado para que se vea en cualquier cliente.
			quotePrefix := ""
			if m.ReplyBody != "" {
				quoted := m.ReplyBody
				if len(quoted) > 300 {
					quoted = quoted[:300] + "…"
				}
				quotePrefix = "> " + strings.ReplaceAll(quoted, "\n", "\n> ") + "\n\n"
			}
mediaURL, fileName, msgType := remoteMedia(m)
			// Stickers: sin URL de imagen, pero con metadata de BridgedSticker.
			if msgType == event.CapMsgSticker {
				bst := &event.BridgedSticker{
					Network: "todus",
					ID:      m.StickerID,
					PackURL: m.StickerPack,
				}
				content := &event.MessageEventContent{
					MsgType: event.CapMsgSticker,
					Body:    m.StickerName,
					Info: &event.FileInfo{
						BridgedSticker: bst,
					},
				}
				return &bridgev2.ConvertedMessage{
					ReplyTo: replyTo,
					Parts: []*bridgev2.ConvertedMessagePart{{
						Type:    event.EventSticker,
						Content: content,
					}},
				}, nil
			}
			if mediaURL == "" {
				content := &event.MessageEventContent{
					MsgType: event.MsgText,
					Body:    forwardText + quotePrefix + data,
				}
				if replyFallbackHTML != "" {
					content.Format = event.FormatHTML
					content.FormattedBody = forwardHTML + replyFallbackHTML + "<br>" + html.EscapeString(data)
				}
				return &bridgev2.ConvertedMessage{
					ReplyTo: replyTo,
					Parts: []*bridgev2.ConvertedMessagePart{{
						Type:    event.EventMessage,
						Content: content,
					}},
				}, nil
			}

			mediaData, err := nc.todus.DownloadMedia(ctx, mediaURL)
			if err != nil {
				// 404 permanente: el adjunto ya no existe en el S3 de ToDus
				// (purgeado). En vez del generico "An error occurred"
				// posteamos un texto legible con la caption si hay.
				if isMediaNotFoundError(err) {
					nc.log.Warn().Str("url", mediaURL).Msg("Media 404: el adjunto ya no existe en S3 de ToDus; se envia texto de respaldo")
					fallback := "📎 [media no disponible: el archivo ya no existe en el servidor de ToDus]"
					if text := forwardText + quotePrefix + data; text != "" {
						fallback += "\n" + text
					}
					content := &event.MessageEventContent{
						MsgType: event.MsgText,
						Body:    fallback,
					}
					return &bridgev2.ConvertedMessage{
						ReplyTo: replyTo,
						Parts: []*bridgev2.ConvertedMessagePart{{
							Type:    event.EventMessage,
							Content: content,
						}},
					}, nil
				}
				// Si el error es transitorio (5xx del S3, connection reset, etc.)
				// no enviamos aviso al usuario; el framework reintentará el
				// procesamiento automáticamente. Solo notificamos errores
				// permanentes (4xx, URLs expiradas, etc.).
				if isTransientMediaError(err) {
					nc.log.Warn().Err(err).Str("url", mediaURL).Msg("Media download failed (transient), will retry")
					return nil, bridgev2.WrapErrorInStatus(err).WithSendNotice(false)
				}
				return nil, fmt.Errorf("%w: %w", bridgev2.ErrMediaDownloadFailed, err)
			}
			mime := http.DetectContentType(mediaData)
			mxc, encrypted, err := intent.UploadMedia(ctx, portal.MXID, mediaData, fileName, mime)
			if err != nil {
				if isTransientMediaError(err) {
					nc.log.Warn().Err(err).Str("url", mediaURL).Msg("Media upload failed (transient), will retry")
					return nil, bridgev2.WrapErrorInStatus(err).WithSendNotice(false)
				}
				return nil, fmt.Errorf("%w: %w", bridgev2.ErrMediaReuploadFailed, err)
			}

			body := fileName
			if data != "" {
				body = forwardText + quotePrefix + data
			} else if forwardText != "" {
				body = forwardText + fileName
			}
			isVoice := msgType == event.CapMsgVoice
			content := &event.MessageEventContent{
				MsgType:  msgType,
				Body:     body,
				FileName: fileName,
				URL:      mxc,
				File:     encrypted,
				Info: &event.FileInfo{
					MimeType: mime,
					Size:     len(mediaData),
				},
			}
			if isVoice {
				content.MSC3245Voice = &event.MSC3245Voice{}
			}
			if replyFallbackHTML != "" {
				capBody := body
				if data != "" && data != fileName {
					capBody = data
				}
				content.Format = event.FormatHTML
				content.FormattedBody = forwardHTML + replyFallbackHTML + "<br>" + html.EscapeString(capBody)
			}
			if m.ImageWidth > 0 {
				content.Info.Width = m.ImageWidth
			}
			if m.ImageHeight > 0 {
				content.Info.Height = m.ImageHeight
			}
			if m.VideoDuration > 0 {
				content.Info.Duration = m.VideoDuration
			}
			if m.VoiceDuration > 0 {
				content.Info.Duration = m.VoiceDuration
			}
			return &bridgev2.ConvertedMessage{
				ReplyTo: replyTo,
				Parts: []*bridgev2.ConvertedMessagePart{{
					Type:    event.EventMessage,
					Content: content,
				}},
			}, nil
		},
	}

	nc.bridge.QueueRemoteEvent(nc.login, evt)
}

// groupIDFromJID saca el id de "grupo@muclight.im.todus.cu[/remitente@im.todus.cu]".
func groupIDFromJID(jid string) string {
	if !strings.Contains(jid, "@muclight.im.todus.cu") {
		return ""
	}
	return jid[:strings.Index(jid, "@")]
}

// groupSenderFromJID saca el teléfono del remitente de un JID de grupo.
func groupSenderFromJID(jid string) string {
	parts := strings.SplitN(jid, "/", 2)
	if len(parts) != 2 {
		return ""
	}
	return extractPhone(parts[1])
}

// bareRemoteID recorta un id remoto de grupo/canal a su parte desnuda:
// quita dominio y recurso del JID ("id@dominio/recurso" -> "id").
// A diferencia de normalizePhone, NO borra guiones: los group_id de ToDus
// son UUIDs con guiones y el portal debe coincidir con el que crea
// AutoLoadRemotes y con el que usa SendGroupMessage.
func bareRemoteID(id string) string {
	id = strings.TrimSpace(id)
	if i := strings.IndexAny(id, "@/"); i >= 0 {
		id = id[:i]
	}
	return id
}

// normalizePhone deja el teléfono en el formato de los JIDs de ToDus:
// sin "+", espacios, guiones ni paréntesis.
func normalizePhone(p string) string {
	p = strings.TrimSpace(p)
	p = strings.TrimPrefix(p, "+")
	return strings.NewReplacer(" ", "", "-", "", "(", "", ")", "").Replace(p)
}

// extractPhone saca el número de un JID tipo "5353598561@im.todus.cu/recurso".
func extractPhone(jid string) string {
	if jid == "" {
		return ""
	}
	if i := strings.Index(jid, "@"); i >= 0 {
		return jid[:i]
	}
	return jid
}

// HandleMatrixMessageRemove se llama cuando un usuario borra un mensaje en Matrix.
// Busca el ID de ToDus almacenado en la base de datos y lo reenvía al sidecar
// para que se elimine del lado remoto.
func (nc *MyNetworkClient) HandleMatrixMessageRemove(ctx context.Context, msg *bridgev2.MatrixMessageRemove) error {
	if msg == nil || msg.TargetMessage == nil || nc.todus == nil {
		return nil
	}
	todusID := strings.TrimPrefix(string(msg.TargetMessage.ID), "todus-")
	if todusID == "" {
		return fmt.Errorf("no se pudo extraer el ID de ToDus del mensaje %s", msg.TargetMessage.ID)
	}
	portalID := string(msg.Portal.ID)
	isGroup := strings.HasPrefix(portalID, groupPortalPrefix)
	isChannel := strings.HasPrefix(portalID, channelPortalPrefix)

	nc.log.Info().
		Str("todus_msg_id", todusID).
		Str("portal", portalID).
		Bool("group", isGroup).
		Msg("borrado desde Matrix, reenviando a ToDus")

	var err error
	switch {
	case isGroup:
		groupID := strings.TrimPrefix(portalID, groupPortalPrefix)
		err = nc.todus.DeleteGroupMessage(ctx, groupID, todusID)
	case isChannel:
		// Los canales no soportan eliminación individual por ahora.
		nc.log.Warn().Str("channel_id", todusID).Msg("borrado en canal: no soportado")
		return nil
	default:
		err = nc.todus.DeleteMessage(ctx, portalID, todusID)
	}
	if err != nil {
		nc.log.Warn().Err(err).Str("todus_msg_id", todusID).Msg("falló el borrado en ToDus")
		return fmt.Errorf("delete to todus: %w", err)
	}
	nc.log.Info().Str("todus_msg_id", todusID).Msg("mensaje eliminado de ToDus")
	return nil
}
