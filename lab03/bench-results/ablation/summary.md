Settings: latency 20ms per RPC, k=8, alpha=3, r=4, ts=100ms, tff=20ms, tcp=200ms, 500 lookups per row, 8 concurrent.

| impl | N | steps mean | steps p95 | steps max | RPCs mean | latency mean (ms) | latency p95 (ms) | linear RPCs mean / max | XOR-closest→owner mean / max | early stop | correct | table size | maintenance RPC/node/s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| kad-plain | 64 | 4.83 | 6 | 8 | 10.15 | 104.7 | 134.6 | 1.61 / 4 | 0.63 / 3 | 0% | 100.0% | 30.6 | 59.1 |
| kad-pb | 64 | 1.82 | 3 | 4 | 4.31 | 39.4 | 65.8 | 0.57 / 1 | - | 100% | 100.0% | 30.8 | 59.6 |
| kad-bs | 64 | 4.73 | 6 | 6 | 10.18 | 100.1 | 126.8 | 1.46 / 2 | 0.79 / 4 | 0% | 100.0% | 30.6 | 58.3 |
| kad-sj | 64 | 4.84 | 6 | 7 | 10.18 | 103.5 | 129.9 | 1.61 / 3 | 0.79 / 4 | 0% | 100.0% | 30.6 | 59.9 |
| kad | 64 | 1.85 | 3 | 4 | 4.29 | 40.0 | 65.7 | 0.63 / 1 | - | 100% | 100.0% | 30.7 | 59.1 |
| kad-plain | 128 | 5.27 | 7 | 9 | 11.23 | 121.3 | 162.8 | 1.75 / 5 | 0.75 / 4 | 0% | 100.0% | 38.9 | 71.5 |
| kad-pb | 128 | 2.19 | 3 | 4 | 5.16 | 50.7 | 77.5 | 0.70 / 1 | - | 100% | 100.0% | 39.1 | 71.7 |
| kad-bs | 128 | 5.02 | 6 | 8 | 10.95 | 112.4 | 139.3 | 1.50 / 5 | 0.65 / 3 | 0% | 100.0% | 38.8 | 71.2 |
| kad-sj | 128 | 5.12 | 6 | 8 | 11.01 | 115.6 | 151.8 | 1.64 / 5 | 0.75 / 4 | 0% | 100.0% | 38.7 | 70.4 |
| kad | 128 | 2.14 | 3 | 4 | 5.19 | 50.1 | 79.1 | 0.62 / 1 | - | 100% | 100.0% | 39.1 | 69.3 |

Maintenance traffic by method (RPC/node/s):

- kad-plain N=64: FindClosest=18.9 GetNeighbors=10.0 Notify=10.0 Ping=20.2
- kad-pb N=64: FindClosest=20.1 GetNeighbors=10.0 Notify=10.0 Ping=19.5
- kad-bs N=64: FindClosest=19.2 GetNeighbors=10.0 Notify=10.0 Ping=19.1
- kad-sj N=64: FindClosest=19.9 GetNeighbors=10.0 Notify=10.0 Ping=20.0
- kad N=64: FindClosest=19.5 GetNeighbors=10.0 Notify=10.0 Ping=19.7
- kad-plain N=128: FindClosest=22.3 GetNeighbors=10.0 Notify=10.0 Ping=29.2
- kad-pb N=128: FindClosest=22.6 GetNeighbors=10.0 Notify=10.0 Ping=29.1
- kad-bs N=128: FindClosest=22.8 GetNeighbors=10.0 Notify=10.0 Ping=28.5
- kad-sj N=128: FindClosest=22.6 GetNeighbors=10.0 Notify=10.0 Ping=27.9
- kad N=128: FindClosest=21.8 GetNeighbors=10.0 Notify=10.0 Ping=27.6

