Settings: latency 20ms per RPC, k=8, alpha=3, r=4, ts=100ms, tff=20ms, tcp=200ms, 500 lookups per row, 8 concurrent.

| impl | N | steps mean | steps p95 | steps max | RPCs mean | latency mean (ms) | latency p95 (ms) | linear RPCs mean / max | XOR-closest→owner mean / max | early stop | correct | table size | maintenance RPC/node/s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| chord | 8 | 1.19 | 2 | 2 | 1.19 | 24.8 | 41.9 | - | - | - | 100.0% | 3.4 | 25.7 |
| kad-plain | 8 | 4.31 | 5 | 6 | 8.31 | 90.2 | 108.2 | 1.31 / 3 | 0.43 / 2 | 0% | 100.0% | 7.0 | 31.8 |
| kad | 8 | 1.18 | 2 | 2 | 2.02 | 24.7 | 42.3 | 0.76 / 1 | - | 100% | 100.0% | 7.0 | 31.7 |
| chord | 16 | 1.66 | 3 | 3 | 1.66 | 34.6 | 62.7 | - | - | - | 100.0% | 4.3 | 26.3 |
| kad-plain | 16 | 4.70 | 6 | 7 | 9.24 | 98.0 | 125.2 | 1.70 / 4 | 0.74 / 3 | 0% | 100.0% | 14.0 | 39.0 |
| kad | 16 | 1.31 | 2 | 2 | 2.71 | 27.6 | 43.1 | 0.62 / 1 | - | 100% | 100.0% | 14.6 | 37.4 |
| chord | 32 | 2.02 | 3 | 4 | 2.02 | 41.8 | 63.3 | - | - | - | 100.0% | 5.5 | 27.8 |
| kad-plain | 32 | 4.50 | 5 | 6 | 9.25 | 94.0 | 108.8 | 1.49 / 3 | 0.50 / 2 | 0% | 100.0% | 22.7 | 46.7 |
| kad | 32 | 1.67 | 3 | 3 | 3.64 | 35.1 | 62.3 | 0.69 / 1 | - | 100% | 100.0% | 22.5 | 50.1 |
| chord | 64 | 2.60 | 4 | 5 | 2.60 | 53.5 | 82.8 | - | - | - | 100.0% | 6.3 | 28.7 |
| kad-plain | 64 | 4.92 | 6 | 9 | 10.25 | 104.8 | 131.0 | 1.66 / 6 | 0.68 / 5 | 0% | 100.0% | 30.5 | 59.3 |
| kad | 64 | 1.84 | 3 | 3 | 4.23 | 39.5 | 65.8 | 0.65 / 1 | - | 100% | 100.0% | 30.7 | 58.7 |
| chord | 128 | 3.14 | 5 | 6 | 3.14 | 64.9 | 103.1 | - | - | - | 100.0% | 7.4 | 30.1 |
| kad-plain | 128 | 5.05 | 6 | 8 | 10.97 | 130.9 | 180.5 | 1.57 / 4 | 0.59 / 3 | 0% | 100.0% | 38.6 | 70.3 |
| kad | 128 | 2.10 | 3 | 4 | 5.07 | 52.5 | 84.8 | 0.62 / 1 | - | 100% | 100.0% | 39.4 | 72.4 |

Maintenance traffic by method (RPC/node/s):

- chord N=8: FindSuccessor=0.7 GetNeighbors=10.0 GetPredecessor=5.0 Notify=10.0
- kad-plain N=8: FindClosest=6.8 GetNeighbors=10.0 Notify=10.0 Ping=5.0
- kad N=8: FindClosest=6.7 GetNeighbors=10.0 Notify=10.0 Ping=5.0
- chord N=16: FindSuccessor=1.3 GetNeighbors=10.0 GetPredecessor=5.0 Notify=10.0
- kad-plain N=16: FindClosest=12.1 GetNeighbors=10.0 Notify=10.0 Ping=6.9
- kad N=16: FindClosest=10.8 GetNeighbors=10.0 Notify=10.0 Ping=6.6
- chord N=32: FindSuccessor=2.8 GetNeighbors=10.0 GetPredecessor=5.0 Notify=10.0
- kad-plain N=32: FindClosest=15.6 GetNeighbors=10.0 Notify=10.0 Ping=11.1
- kad N=32: FindClosest=17.8 GetNeighbors=10.0 Notify=10.0 Ping=12.2
- chord N=64: FindSuccessor=3.7 GetNeighbors=10.0 GetPredecessor=5.0 Notify=10.0
- kad-plain N=64: FindClosest=19.6 GetNeighbors=10.0 Notify=10.0 Ping=19.8
- kad N=64: FindClosest=18.9 GetNeighbors=10.0 Notify=10.0 Ping=19.9
- chord N=128: FindSuccessor=5.1 GetNeighbors=10.0 GetPredecessor=5.0 Notify=10.0
- kad-plain N=128: FindClosest=21.8 GetNeighbors=10.0 Notify=10.0 Ping=28.5
- kad N=128: FindClosest=23.5 GetNeighbors=10.0 Notify=10.0 Ping=28.9

Failures (lookups whose answer is the true live owner):

- chord N=8: kill 1/8: 95.0% correct right after, 100.0% after 3s; kill 2/8: 81.0% correct right after, 100.0% after 3s
- kad-plain N=8: kill 1/8: 96.5% correct right after, 100.0% after 3s; kill 2/8: 82.0% correct right after, 100.0% after 3s
- kad N=8: kill 1/8: 100.0% correct right after, 100.0% after 3s; kill 2/8: 100.0% correct right after, 100.0% after 3s
- chord N=16: kill 2/16: 85.0% correct right after, 100.0% after 3s; kill 4/16: 80.0% correct right after, 100.0% after 3s
- kad-plain N=16: kill 2/16: 100.0% correct right after, 100.0% after 3s; kill 4/16: 84.0% correct right after, 100.0% after 3s
- kad N=16: kill 2/16: 100.0% correct right after, 100.0% after 3s; kill 4/16: 100.0% correct right after, 100.0% after 3s
- chord N=32: kill 3/32: 87.5% correct right after, 100.0% after 3s; kill 8/32: 92.5% correct right after, 100.0% after 3s
- kad-plain N=32: kill 3/32: 100.0% correct right after, 100.0% after 3s; kill 8/32: 93.0% correct right after, 100.0% after 3s
- kad N=32: kill 3/32: 100.0% correct right after, 100.0% after 3s; kill 8/32: 99.0% correct right after, 100.0% after 3s
- chord N=64: kill 6/64: 95.5% correct right after, 100.0% after 3s; kill 16/64: 86.5% correct right after, 100.0% after 3s
- kad-plain N=64: kill 6/64: 99.5% correct right after, 100.0% after 3s; kill 16/64: 93.5% correct right after, 100.0% after 3s
- kad N=64: kill 6/64: 100.0% correct right after, 100.0% after 3s; kill 16/64: 100.0% correct right after, 100.0% after 3s
- chord N=128: kill 13/128: 97.5% correct right after, 100.0% after 3s; kill 32/128: 92.5% correct right after, 100.0% after 3s
- kad-plain N=128: kill 13/128: 99.0% correct right after, 100.0% after 3s; kill 32/128: 95.0% correct right after, 95.0% after 3s
- kad N=128: kill 13/128: 100.0% correct right after, 100.0% after 3s; kill 32/128: 98.0% correct right after, 100.0% after 3s
