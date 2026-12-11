package main

import (
	"fmt"
	"sync"
)

type Queue struct {
	mu        sync.Mutex
	processus map[string]chan Message
	origine   map[int64]string
	fin       chan struct{}
}

func nouvelleQueue() *Queue {
	return &Queue{
		processus: make(map[string]chan Message),
		origine:   make(map[int64]string),
		fin:       make(chan struct{}),
	}
}

// Une boîte par processus conserve l'ordre des messages même si le lecteur est occupé.
func (q *Queue) distribuer(boite <-chan Message, in chan<- Message) {
	var attente []Message
	for {
		var sortie chan<- Message
		var prochain Message
		if len(attente) > 0 {
			sortie, prochain = in, attente[0]
		}
		select {
		case <-q.fin:
			return
		case m := <-boite:
			attente = append(attente, m)
		case sortie <- prochain:
			attente[0] = Message{}
			attente = attente[1:]
		}
	}
}

func (q *Queue) ajouter(id string) (<-chan Message, chan<- Message, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, existe := q.processus[id]; existe {
		return nil, nil, fmt.Errorf("processus déjà inscrit : %s", id)
	}
	in, out := make(chan Message), make(chan Message)
	boite := make(chan Message)
	go q.distribuer(boite, in)
	for autre, canal := range q.processus {
		canal <- Message{Status: "new", Message: id}
		boite <- Message{Status: "new", Message: autre}
	}
	q.processus[id] = boite
	go q.ecouter(id, out)
	return in, out, nil
}

func (q *Queue) ecouter(id string, out <-chan Message) {
	for {
		select {
		case <-q.fin:
			return
		case m := <-out:
			q.transmettre(id, m)
		}
	}
}

func (q *Queue) transmettre(source string, m Message) {
	q.mu.Lock()
	defer q.mu.Unlock()
	select {
	case <-q.fin:
		return
	default:
	}
	switch m.Status {
	case "put", "kill":
		cible, existe := q.processus[m.Destinataire]
		if !existe {
			q.processus[source] <- Message{ID: m.ID, Status: "error", Message: "Destinataire inconnu : " + m.Destinataire}
			return
		}
		if m.Status == "put" {
			q.origine[m.ID] = source
		}
		cible <- m
	case "ok", "error":
		if id, existe := q.origine[m.ID]; existe {
			q.processus[id] <- m
			delete(q.origine, m.ID)
		}
	}
}

// Attendre la fin du dernier transfert avant d'arrêter les boîtes.
func (q *Queue) fermer() {
	q.mu.Lock()
	defer q.mu.Unlock()
	close(q.fin)
}
