package algorithm

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"math"
	"mynode/pkg/algorithm/crypto_tool"
	"mynode/pkg/common"
	"mynode/pkg/node"
	"os"
	"sort"
	"time"
)

var client_timeout int = 1

func Pbft_client(n *node.Node) {
	f := int((n.NumNodes - 1) / 3)
	threshold_low = f + 1

	init_state(n)

	time.Sleep(3 * time.Second)

	n.State.Client_clock = 1
	n.State.View = 0
	n.State.LeaderNode = "node1"

	timelist := []int64{}

	log.Println("Request start")

	start := time.Now()

	for i := 0; i < 10000; i++ {

		//log.Println("[PBFT_CLIENT] send request", n.State.Client_clock)
		n.State.Reply_list = []common.Message{}

		msg, err := Send_request(n, common.Operation{})
		if err != nil {
			log.Println("[PBFT_CLIENT] Send request error:%w", err)
			continue
		}

		send_time := time.Now()

		err = Receive_reply(n)

		if errors.Is(err, ErrTimeOut) {
			log.Println("[PBFT_CLIENT]Time out Request")

			msg.Header.To = "BC"

			for {
				n.Send(msg)
				//client_timeout = client_timeout * 2
				err = Receive_reply(n)

				if err == nil {
					break
				}

				if !errors.Is(err, ErrTimeOut) {
					log.Panicln(err)
				}

			}

		} else if err != nil {
			log.Println("[PBFT_CLIENT] Receive reply error:%w", err)
		}
		receive_time := time.Now()
		//log.Println("[PBFT_CLIENT] Collect operation:", receive_time.Sub(send_time))

		timelist = append(timelist, int64(receive_time.Sub(send_time)))

	}

	end := time.Now()
	log.Println("Request Finish")

	startNs := start.UnixNano()
	endNs := end.UnixNano()

	PrintLatencyStats(n, timelist)
	LatencyStore(n.Me, startNs, endNs, timelist)

}

func Send_request(n *node.Node, operation common.Operation) (common.Message, error) {

	var msg common.Message

	msg.Header.From = n.Me
	msg.Header.To = n.State.LeaderNode
	msg.Header.Command = common.CmdRequest

	req := &common.Request{}
	req.Operation = operation
	req.Timestamp = n.State.Client_clock
	req.Client = n.Me

	msg.Body = req

	digest, err := crypto_tool.MakeDigest(msg.Body)
	if err != nil {
		return common.Message{}, fmt.Errorf("digest failed: %+v err=%v", msg, err)
	}

	sig, err := crypto_tool.SignDigest(digest, n.Key_list, crypto_tool.Hmac)
	if err != nil {
		return common.Message{}, fmt.Errorf("[PBFT_CLIENT] sign failed: %+v err=%v", msg, err)
	}

	msg.Header.Signature = sig

	n.Send(msg)

	return msg, nil
}

func Receive_reply(n *node.Node) error {
	timeout := time.After(time.Duration(client_timeout) * time.Second)

	for len(n.State.Reply_list) != threshold_low {
		select {
		case reply := <-n.Receive_ch:

			err := ValidateCommon(n, reply)
			if err != nil {
				continue
			}

			err = ValidateCommand(n, reply)
			if err != nil {
				continue
			}

			n.State.Reply_list = append(n.State.Reply_list, reply)

		case <-timeout:
			client_timeout = client_timeout * client_timeout

			return ErrTimeOut
		}

	}

	if n.State.View != n.State.Reply_list[0].Body.(*common.Reply).View {
		n.State.View = n.State.Reply_list[0].Body.(*common.Reply).View
		n.State.LeaderNode = fmt.Sprintf("node%d", n.State.View%uint64(n.NumNodes)+1)
	}

	n.State.Client_clock++

	return nil
}

func PrintLatencyStats(node *node.Node, latencies []int64) {
	n := len(latencies)
	if n == 0 {
		fmt.Println("no latency data")
		return
	}

	// コピーしてソート（元データ破壊しない）
	data := make([]int64, n)
	copy(data, latencies)
	sort.Slice(data, func(i, j int) bool {
		return data[i] < data[j]
	})

	// min / max
	min := data[0]
	max := data[n-1]

	// 平均
	var sum int64
	for _, v := range data {
		sum += v
	}
	mean := float64(sum) / float64(n)

	// 分散・標準偏差
	var variance float64
	for _, v := range data {
		diff := float64(v) - mean
		variance += diff * diff
	}
	variance /= float64(n)
	stddev := math.Sqrt(variance)

	// パーセンタイル
	p := func(percent float64) int64 {
		idx := int(math.Ceil(percent*float64(n))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= n {
			idx = n - 1
		}
		return data[idx]
	}

	p50 := p(0.50)
	p90 := p(0.90)
	p95 := p(0.95)
	p99 := p(0.99)

	// スループット
	totalTimeNs := sum
	throughput := float64(n) / (float64(totalTimeNs) / 1e9)

	// 出力
	fmt.Println("==== Latency Statistics ====\n")

	fmt.Printf("Node count  : %d\n", node.NumNodes)
	fmt.Printf("count        : %d\n\n", n)
	fmt.Printf("min          : %.3f ms\n", float64(min)/1e6)
	fmt.Printf("max          : %.3f ms\n", float64(max)/1e6)
	fmt.Printf("mean         : %.3f ms\n", mean/1e6)
	fmt.Printf("variance     : %.3f ms^2\n", variance/1e12)
	fmt.Printf("stddev       : %.3f ms\n", stddev/1e6)
	fmt.Println("---- percentiles ----")
	fmt.Printf("p50          : %.3f ms\n", float64(p50)/1e6)
	fmt.Printf("p90          : %.3f ms\n", float64(p90)/1e6)
	fmt.Printf("p95          : %.3f ms\n", float64(p95)/1e6)
	fmt.Printf("p99          : %.3f ms\n", float64(p99)/1e6)
	fmt.Println("----------------------")
	fmt.Printf("throughput   : %.2f req/sec\n", throughput)

}

func LatencyStore(
	nodeName string,
	startNs int64,
	endNs int64,
	latencies []int64,
) error {

	path := fmt.Sprintf("/var/log/%s_latency.csv", nodeName)

	f, err := os.OpenFile(
		path,
		os.O_CREATE|os.O_WRONLY|os.O_APPEND,
		0644,
	)
	if err != nil {
		return err
	}
	defer f.Close()

	w := bufio.NewWriter(f)

	// 実験全体の情報
	fmt.Fprintf(w, "# start_ns,end_ns,count\n")
	fmt.Fprintf(w, "%d,%d,%d\n", startNs, endNs, len(latencies))
	fmt.Fprintf(w, "latency_ns\n")

	// 各リクエストの latency
	for _, lat := range latencies {
		fmt.Fprintf(w, "%d\n", lat)
	}

	return w.Flush()
}
