package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/joho/godotenv"
)


type consistentHash struct {
	keys []uint32
	hashMap map[uint32]string
	replicas int
}

func newConsistentHash (replicas int) *consistentHash {
	return &consistentHash{
		keys : make([]uint32, 0),
		hashMap : make(map[uint32]string),
		replicas : replicas,
	}
}

func hashKey (keyString string) uint32{
	hash := sha256.Sum256([]byte(keyString)) // hash is a 32 byte number
	return binary.BigEndian.Uint32(hash[:4])  // we are returning 4 byte number (32 bits)
}

func (c *consistentHash) addNode(node string){
	for i := 0;i<c.replicas;i++ {
		hash := hashKey(fmt.Sprintf("%s-%d",node,i))
		c.keys = append(c.keys,hash)
		c.hashMap[hash] = node
	}

	slices.Sort(c.keys)

}

func (c *consistentHash) getNode(key string) string{
	if len(c.keys) == 0 {
		return ""
	}
	hash := hashKey(key)
	idx := sort.Search(len(c.keys),func(i int) bool {
		return c.keys[i]>=hash
	})

	if idx == len(c.keys) {
		idx = 0
	}

	return c.hashMap[c.keys[idx]]
}

func moduloRoute(userID int,nodeCount int) int{
	return userID % nodeCount
}

func main(){
	err:= godotenv.Load()
	if err != nil{
		log.Fatal(err)
	}

	dbUser := os.Getenv("DBUSER")
	dbPass := os.Getenv("DBPASS")
	dbName := os.Getenv("DBNAME")
	dbHost := os.Getenv("DBHOST")
	ports := strings.Split(os.Getenv("SHARD_PORTS"),",")

	var connections []*sql.DB
	dbHashMap := make(map[string]*sql.DB)
	for _,port := range ports {
		dsn := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s",dbUser,dbPass,dbHost,port,dbName)

		connection, err := sql.Open("mysql", dsn)


		if err != nil {
			log.Fatal(err)
		}
		defer connection.Close()
		connection.SetMaxOpenConns(10)
		connection.SetMaxIdleConns(5)
		connection.SetConnMaxLifetime(time.Minute * 3)
		var pingErr error
		maxRetries := 15
		for j := 0; j < maxRetries; j++ {
			pingErr = connection.Ping()
			if pingErr == nil {
				break
			}
			log.Printf("Waiting for database on port %s to initialize (attempt %d/%d)...", port, j+1, maxRetries)
			time.Sleep(2 * time.Second)
		}

		if pingErr != nil {
			log.Fatalf("Failed to ping database on port %s after retries: %v", port, pingErr)
		}
		dbHashMap[fmt.Sprintf("shard-%d",len(connections))] = connection
		connections = append(connections,connection)		

	}
	for _, conn := range connections {
		defer conn.Close()
	}

	fmt.Println("databases connected")

	numUsers := 1000
	nodes4 := 4
	nodes5 := 5



	ch4 := newConsistentHash(100)
	ch5 := newConsistentHash(100)

	for i:=0;i<nodes4;i++ {
		ch4.addNode(fmt.Sprintf("shard-%d",i))
		ch5.addNode(fmt.Sprintf("shard-%d",i))
	}
	ch5.addNode(fmt.Sprintf("shard-%d",4))

	concurrencyLimit := 15
	sem := make(chan struct{},concurrencyLimit)
	var wg sync.WaitGroup
	// initial load of users 
	for i:=0;i<numUsers;i++ {
		wg.Add(2)

		go func(userID int){
			defer wg.Done()
			sem<-struct{}{}
			defer func(){<-sem}()
			node := moduloRoute(userID,nodes4)
			userName := fmt.Sprintf("user-%d",userID)
			nodeName := fmt.Sprintf("shard-%d",node)
			dbHashMap[nodeName].Exec("insert ignore into users_mod values (?,?)",userID,userName)			
		}(i)

		go func(userID int){
			defer wg.Done()
			sem<-struct{}{}
			defer func(){<-sem}()
			nodeName := ch4.getNode(fmt.Sprintf("user-%d",userID))
			userName := fmt.Sprintf("user-%d",userID)
			dbHashMap[nodeName].Exec("insert ignore into users_ch values(?,?)",userID,userName)
		}(i)


	}
	wg.Wait()

	// migration when using modulo routing
	moduloMoves := 0
	start := time.Now()
	for i:=0;i<numUsers;i++{
		oldNodeIdx := moduloRoute(i,nodes4)
		newNodeIdx := moduloRoute(i,nodes5)
		if(oldNodeIdx != newNodeIdx){
			moduloMoves++
			wg.Add(1)
			go func(userID,oldNodeIdx,newNodeIdx int){
				defer wg.Done()
				sem<-struct{}{}
				defer func(){<-sem}()
				oldNode := fmt.Sprintf("shard-%d",oldNodeIdx)
				newNode := fmt.Sprintf("shard-%d",newNodeIdx)
				userName := fmt.Sprintf("user-%d",userID)
				_, err := dbHashMap[newNode].Exec("insert ignore into users_mod values (?,?)", userID, userName)
				if err == nil {
					dbHashMap[oldNode].Exec("delete from users_mod where id = ?", userID)
				} else {
					log.Printf("Migration failed for user %d: %v", userID, err)
				}
			}(i,oldNodeIdx,newNodeIdx)
		}
	}
	wg.Wait()
	moduloDuration := time.Since(start)

	// migration when we are using consistent hash routing

	consistentHashMoves := 0
	start = time.Now()
	for i:=0;i<numUsers;i++ {
		userName := fmt.Sprintf("user-%d",i)
		oldNode := ch4.getNode(userName)
		newNode := ch5.getNode(userName)
		if(oldNode!=newNode){
			consistentHashMoves++;
			wg.Add(1)
			go func(userID int, oldNode, newNode, userName string){
				defer wg.Done()
				sem<-struct{}{}
				defer func(){<-sem}()
				_, err := dbHashMap[newNode].Exec("insert ignore into users_ch values (?,?)", userID, userName)
				if err == nil {
					dbHashMap[oldNode].Exec("delete from users_ch where id = ?", userID)
				} else {
					log.Printf("Migration failed for user %d: %v", userID, err)
				}


			}(i,oldNode,newNode,userName)
		}
	}
	wg.Wait()
	chDuration := time.Since(start)

	fmt.Printf("Total Records: %d\n", numUsers)
	fmt.Printf("Modulo Hashing Migration (4 to 5 nodes): %d records moved (%.2f%%)\n", moduloMoves, float64(moduloMoves)/float64(numUsers)*100)
	fmt.Printf("Modulo Hashing Migration (4 to 5 nodes): Time taken to move the records: %s\n",moduloDuration)
	fmt.Printf("Consistent Hashing Migration (4 to 5 nodes): %d records moved (%.2f%%)\n", consistentHashMoves, float64(consistentHashMoves)/float64(numUsers)*100)
	fmt.Printf("Consistent Hashing Migration (4 to 5 nodes): Time taken to move the records: %s\n",chDuration)


}