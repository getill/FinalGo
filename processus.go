package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"time"
)

type Message struct {
	ID           int64
	Destinataire string
	Status       string
	Message      string
}

//go:embed villes.json
var donnees []byte

type processusConnus map[string]bool

func (p processusConnus) enregistrer(m Message) {
	if m.Status == "new" {
		p[m.Message] = true
	}
}

func premier_proc(in <-chan Message, out chan<- Message) {
	var villes []json.RawMessage
	if err := json.Unmarshal(donnees, &villes); err != nil || len(villes) == 0 {
		panic("villes.json doit contenir au moins une ville")
	}
	connus := make(processusConnus)
	enAttente := make(map[int64]bool)
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	var count int64
	for {
		select {
		case recu := <-in:
			connus.enregistrer(recu)
			switch recu.Status {
			case "ok", "error":
				delete(enAttente, recu.ID)
				if recu.Status == "error" {
					fmt.Println(recu.ID, recu.Message)
				}
			case "kill":
				return
			}
		case <-ticker.C:
			if connus["parser"] {
				ville := villes[count%int64(len(villes))]
				count++
				enAttente[count] = true
				out <- Message{ID: count, Destinataire: "parser", Status: "put", Message: string(ville)}
			}
		}
	}
}

func parser(in <-chan Message, out chan<- Message) {
	connus := make(processusConnus)
	for recu := range in {
		connus.enregistrer(recu)
		switch recu.Status {
		case "kill":
			return
		case "put":
			var ville map[string]any
			reponse := Message{ID: recu.ID, Status: "ok"}
			if err := json.Unmarshal([]byte(recu.Message), &ville); err != nil {
				reponse.Status, reponse.Message = "error", err.Error()
			} else if ville == nil {
				reponse.Status, reponse.Message = "error", "Objet JSON attendu"
			} else {
				fmt.Println(ville)
			}
			out <- reponse
		}
	}
}

func tueur(in <-chan Message, out chan<- Message) {
	connus := make(processusConnus)
	delai := time.NewTimer(14 * time.Second)
	defer delai.Stop()
	for {
		select {
		case recu := <-in:
			if recu.Status == "kill" {
				return
			}
			connus.enregistrer(recu)
		case <-delai.C:
			for id := range connus {
				out <- Message{Destinataire: id, Status: "kill"}
			}
			return
		}
	}
}
