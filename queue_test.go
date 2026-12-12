package main

import (
	"testing"
	"time"
)

func recevoir(t *testing.T, in <-chan Message) Message {
	t.Helper()
	select {
	case m := <-in:
		return m
	case <-time.After(time.Second):
		t.Fatal("réception bloquée")
		return Message{}
	}
}

func TestRoutage(t *testing.T) {
	q := nouvelleQueue()
	defer q.fermer()
	a, envoiA, _ := q.ajouter("a")
	b, envoiB, _ := q.ajouter("b")
	if _, _, err := q.ajouter("a"); err == nil {
		t.Fatal("doublon accepté")
	}
	if recevoir(t, a) != (Message{Status: "new", Message: "b"}) || recevoir(t, b) != (Message{Status: "new", Message: "a"}) {
		t.Fatal("annonces incorrectes")
	}
	envoiA <- Message{ID: 1, Status: "put", Destinataire: "absent"}
	if m := recevoir(t, a); m.ID != 1 || m.Status != "error" || m.Message == "" {
		t.Fatal(m)
	}
	c, reponse, _ := q.ajouter("c")
	recevoir(t, a)
	recevoir(t, b)
	recevoir(t, c)
	recevoir(t, c)
	envoiA <- Message{ID: 2, Status: "put", Destinataire: "c"}
	envoiB <- Message{ID: 3, Status: "put", Destinataire: "c"}
	premier, second := recevoir(t, c), recevoir(t, c)
	reponse <- Message{ID: second.ID, Status: "ok"}
	reponse <- Message{ID: premier.ID, Status: "ok"}
	if recevoir(t, a).ID != 2 || recevoir(t, b).ID != 3 {
		t.Fatal("mauvais émetteur")
	}
}

func TestParser(t *testing.T) {
	in, out := make(chan Message), make(chan Message)
	fin := make(chan struct{})
	go func() { parser(in, out); close(fin) }()
	for texte, statut := range map[string]string{`{"ville":"Paris"}`: "ok", "{": "error", "null": "error"} {
		in <- Message{ID: 17, Status: "put", Message: texte}
		m := recevoir(t, out)
		if m.ID != 17 || m.Status != statut || m.Destinataire != "" || (statut == "error" && m.Message == "") {
			t.Fatal(m)
		}
	}
	in <- Message{Status: "kill"}
	select {
	case <-fin:
	case <-time.After(time.Second):
		t.Fatal("parser encore actif")
	}
}
