package mailer

import (
	"crypto/tls"
	"fmt"
	"mime"
	"net"
	"net/mail"
	"net/smtp"
	"strings"
)

// Send 使用 SMTP 发送纯文本邮件。
// 端口 465 走隐式 TLS，其他端口走 STARTTLS（由 net/smtp 自动协商）。
func Send(host string, port int, user, pass, from, to, subject, body string) error {
	addr := net.JoinHostPort(host, fmt.Sprintf("%d", port))
	message := buildMessage(from, to, subject, body)
	envelopeFrom := parseAddress(from)

	if port == 465 {
		conn, err := tls.Dial("tcp", addr, &tls.Config{ServerName: host})
		if err != nil {
			return err
		}
		client, err := smtp.NewClient(conn, host)
		if err != nil {
			_ = conn.Close()
			return err
		}
		defer client.Close()

		if user != "" {
			if err := client.Auth(smtp.PlainAuth("", user, pass, host)); err != nil {
				return err
			}
		}
		if err := client.Mail(envelopeFrom); err != nil {
			return err
		}
		if err := client.Rcpt(to); err != nil {
			return err
		}
		writer, err := client.Data()
		if err != nil {
			return err
		}
		if _, err := writer.Write(message); err != nil {
			return err
		}
		if err := writer.Close(); err != nil {
			return err
		}
		return client.Quit()
	}

	var auth smtp.Auth
	if user != "" {
		auth = smtp.PlainAuth("", user, pass, host)
	}
	return smtp.SendMail(addr, auth, envelopeFrom, []string{to}, message)
}

func parseAddress(value string) string {
	parsed, err := mail.ParseAddress(value)
	if err != nil {
		return value
	}
	return parsed.Address
}

func buildMessage(from, to, subject, body string) []byte {
	encodedSubject := mime.QEncoding.Encode("UTF-8", subject)
	headers := []string{
		"From: " + from,
		"To: " + to,
		"Subject: " + encodedSubject,
		"MIME-Version: 1.0",
		"Content-Type: text/plain; charset=UTF-8",
		"Content-Transfer-Encoding: 8bit",
	}
	return []byte(strings.Join(headers, "\r\n") + "\r\n\r\n" + body)
}
