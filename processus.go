package main

import (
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

func premier_proc(in <-chan Message, out chan<- Message) {
	processusConnus := make(map[string]bool)
	enAttente := make(map[int64]bool)
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	var count int64
	for {
		select {
		case recu := <-in:
			if recu.Status == "ok" || recu.Status == "error" {
				delete(enAttente, recu.ID)
			}
			if recu.Status == "error" {
				fmt.Println(recu.ID, recu.Message)
			}
			if recu.Status == "new" {
				processusConnus[recu.Message] = true
			}
			if recu.Status == "kill" {
				return
			}
		case <-ticker.C:
			if processusConnus["parser"] {
				count++
				enAttente[count] = true
				out <- Message{
					ID:           count,
					Destinataire: "parser",
					Status:       "put",
					Message:      `{"ville": "Paris", "pays": "France", "population": 2102650, "langue": "français", "monnaie": "EUR", "latitude": 48.8566, "longitude": 2.3522, "capitale": true}`,
				}
			}
		}
	}
}

func parser(in <-chan Message, out chan<- Message) {
	for recu := range in {
		if recu.Status == "kill" {
			break
		}
		if recu.Status == "put" {
			ville := make(map[string]any)
			err := json.Unmarshal([]byte(recu.Message), &ville)
			if err == nil {
				fmt.Println(ville)
			} else {
				fmt.Println(err)
			}
		}
	}
}
