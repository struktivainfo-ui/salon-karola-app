# WhatsApp-Terminanfragen einrichten

Der Bot zeigt freie Zeiten aus dem Salon-Kalender und legt danach nur eine offene Anfrage fuer das Team an. Er erstellt niemals selbst einen Termin.

## Render-Variablen

Die folgenden Werte ausschliesslich in Render als Environment Variables hinterlegen, niemals in Git:

```text
WHATSAPP_PROVIDER=meta
WHATSAPP_ACCESS_TOKEN=
WHATSAPP_PHONE_NUMBER_ID=
WHATSAPP_GRAPH_API_VERSION=
WHATSAPP_VERIFY_TOKEN=
WHATSAPP_APP_SECRET=
```

`WHATSAPP_GRAPH_API_VERSION` ist die in der Meta-Dokumentation aktuell angegebene Graph-API-Version, zum Beispiel im Format `vXX.X`. `WHATSAPP_VERIFY_TOKEN` ist ein selbst gewaehlter, langer geheimer Wert. `WHATSAPP_APP_SECRET` stammt aus der Meta-App. Beide Werte werden fuer die sichere Webhook-Pruefung benoetigt.

## Meta-Webhook

In der Meta WhatsApp Cloud API als Callback-URL eintragen:

```text
https://salon-karola-crm.onrender.com/webhooks/whatsapp
```

Als Verify Token denselben Wert wie `WHATSAPP_VERIFY_TOKEN` verwenden. Fuer den Bot das Webhook-Feld `messages` abonnieren.

## Testablauf

1. Dem Salon bei WhatsApp schreiben: `Termin 18.09.2099`.
2. Der Bot nennt die aktuell freien Startzeiten aus dem Kalender.
3. Mit einer angebotenen Uhrzeit antworten, zum Beispiel `10:00`.
4. In der Salon-App unter `WhatsApp` erscheint die Anfrage als offen.
5. Den freien Slot im Kalender pruefen und den Termin erst danach manuell anlegen.
6. Die Anfrage in der WhatsApp-Ansicht als erledigt oder abgelehnt markieren.

## Datenschutz und Grenzen

- Der Bot verarbeitet nur eingehende WhatsApp-Nachrichten und die fuer die Anfrage notwendige Telefonnummer, Name, Datum und Uhrzeit.
- Bestehende Kundendaten und Termine werden nicht automatisch veraendert.
- Die Webhook-Signatur wird vor der Verarbeitung geprueft.
- Fuer proaktive Nachrichten ausserhalb des WhatsApp-Antwortfensters gelten die Meta-Vorgaben fuer Nachrichtenvorlagen.
