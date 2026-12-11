package main

import "sync"

func main() {
	q := nouvelleQueue()
	defer q.fermer()
	var actifs sync.WaitGroup
	lancer := func(id string, processus func(<-chan Message, chan<- Message)) {
		in, out, err := q.ajouter(id)
		if err != nil {
			panic(err)
		}
		actifs.Add(1)
		go func() {
			defer actifs.Done()
			processus(in, out)
		}()
	}
	lancer("emetteur", premier_proc)
	lancer("parser", parser)
	lancer("tueur", tueur)
	actifs.Wait()
}
