import gleam/erlang/process
import gleam/float
import gleam/int
import gleam/io
import gleam/list
import gleam/otp/actor
import gleam/time/duration
import gleam/time/timestamp
import messages.{
  type BossMsg, type WorkerMsg, Gossip, PushSum, ReceiveAck, Start, Terminate,
}
import worker

pub type BossState {
  BossState(
    topology: String,
    algorithm: String,
    num_nodes: Int,
    workers: List(process.Subject(WorkerMsg)),
    ack_count: Int,
    failure_prob: Float,
    start_time: timestamp.Timestamp,
  )
}

pub fn handle(state: BossState, msg: BossMsg) -> actor.Next(BossState, BossMsg) {
  case msg {
    Start(boss_subject) -> {
      //Create workers
      let workers =
        list.range(1, state.num_nodes)
        |> list.index_map(fn(_, i) {
          let worker_state =
            worker.WorkerState(
              [],
              boss_subject,
              0,
              int.to_float(i),
              1.0,
              0.0,
              0,
            )
          let assert Ok(worker_actor) =
            actor.new(worker_state)
            |> actor.on_message(worker.handle)
            |> actor.start()
          worker_actor.data
        })

      // Update boss state with the list of worker subjects
      let state =
        BossState(
          state.topology,
          state.algorithm,
          state.num_nodes,
          workers,
          state.ack_count,
          state.failure_prob,
          state.start_time,
        )

      // Assign neighbors based on topology and update worker states
      assign_neighbors(state.topology, workers)

      io.println(
        "Boss started with topology: "
        <> state.topology
        <> " and algorithm: "
        <> state.algorithm,
      )
      //Record start time
      let state =
        BossState(
          state.topology,
          state.algorithm,
          state.num_nodes,
          workers,
          state.ack_count,
          state.failure_prob,
          timestamp.system_time(),
        )

      // Pick a random worker and send the initial message
      let total = list.length(workers)
      case total {
        0 -> actor.continue(state)
        _ -> {
          // int.random(n) returns a value in [0, n)
          let idx = int.random(total)
          // Get the element at idx by dropping idx elements and taking the first
          let tail = list.drop(workers, idx)
          case list.first(tail) {
            Ok(worker_subject) -> {
              case state.algorithm {
                "gossip" -> actor.send(worker_subject, Gossip)
                "push-sum" ->
                  actor.send(
                    worker_subject,
                    PushSum(int.to_float(idx + 1), 1.0),
                  )
                _ -> io.println("Unknown algorithm: " <> state.algorithm)
              }
            }
            Error(_) ->
              io.println(
                "Failed to pick a worker at index " <> int.to_string(idx),
              )
          }
          actor.continue(state)
        }
      }
      //Calculate num_failures based on failure_prob and num_nodes
      let num_failures =
        float.round(state.failure_prob *. int.to_float(state.num_nodes))

      io.println(
        "Simulating failures: "
        <> int.to_string(num_failures)
        <> " nodes will fail.",
      )
      //Fail num_failures random workers in a staggered manner
      case num_failures {
        0 -> state.workers
        _ -> {
          list.fold(list.range(1, num_failures), [], fn(acc, _) {
            let new_workers_list =
              list.filter(state.workers, fn(w) {
                list.contains(acc, w) == False
              })
            let fail_idx = int.random(new_workers_list |> list.length())
            let tail = list.drop(new_workers_list, fail_idx)
            case list.first(tail) {
              Ok(fail_worker_subject) -> {
                // Send Terminate message to the selected worker
                actor.send(fail_worker_subject, Terminate)
                let killed_workers = list.append(acc, [fail_worker_subject])
                let new_workers_list =
                  list.filter(state.workers, fn(w) {
                    list.contains(killed_workers, w) == False
                  })
                assign_neighbors(state.topology, new_workers_list)
                // Sleep for a short duration to stagger failures
                process.sleep(10)
                killed_workers
              }
              Error(_) -> {
                io.println(
                  "Failed to pick a worker to fail at index "
                  <> int.to_string(fail_idx),
                )
                acc
              }
            }
          })
        }
      }
      let new_state =
        BossState(
          state.topology,
          state.algorithm,
          state.num_nodes - num_failures,
          state.workers,
          state.ack_count,
          state.failure_prob,
          state.start_time,
        )
      actor.continue(new_state)
    }

    ReceiveAck -> {
      let new_ack_count = state.ack_count + 1
      case new_ack_count >= state.num_nodes {
        True -> {
          //Record end time and print duration
          let end_time = timestamp.system_time()
          let d = timestamp.difference(state.start_time, end_time)
          let #(seconds, nanoseconds) = duration.to_seconds_and_nanoseconds(d)

          io.println(
            "Total time taken (in milliseconds): "
            <> int.to_string({ seconds * 1000 } + { nanoseconds / 1_000_000 }),
          )
          io.println("All workers have acknowledged. Boss terminating.")
          list.each(state.workers, fn(worker_subject) {
            actor.send(worker_subject, Terminate)
          })
          actor.stop()
        }
        False -> {
          actor.continue(BossState(
            state.topology,
            state.algorithm,
            state.num_nodes,
            state.workers,
            new_ack_count,
            state.failure_prob,
            state.start_time,
          ))
        }
      }
    }
  }
}

pub fn assign_neighbors(
  topology: String,
  workers: List(process.Subject(WorkerMsg)),
) {
  case topology {
    "Full" -> {
      list.each(workers, fn(worker_subject) {
        let neighbors = list.filter(workers, fn(w) { w != worker_subject })
        actor.send(worker_subject, messages.AssignNeighbors(neighbors))
      })
    }

    "Line" -> {
      assign_neighbors_line([], workers)
    }

    "ThreeDGrid" -> {
      let total = list.length(workers)
      let side = cube_side(total)
      assign_neighbors_3d(workers, side, 0, workers)
    }

    "ImperfectThreeDGrid" -> {
      let total = list.length(workers)
      let side = cube_side(total)
      assign_neighbors_3d(workers, side, 0, workers)
      // Add one random neighbor to each worker
      list.each(workers, fn(worker_subject) {
        let tail = list.filter(workers, fn(w) { w != worker_subject })
        let total = list.length(tail)
        case total {
          0 -> Nil
          _ -> {
            let idx = int.random(total)
            let drop_tail = list.drop(tail, idx)
            case list.first(drop_tail) {
              Ok(random_neighbor) -> {
                // Send message to add this random neighbor
                actor.send(
                  worker_subject,
                  messages.AppendNeighbors([random_neighbor]),
                )
              }
              Error(_) -> {
                io.println(
                  "Failed to pick a random neighbor at index "
                  <> int.to_string(idx),
                )
              }
            }
          }
        }
      })
    }
    _ -> io.println("Topology not implemented: " <> topology)
  }
}

fn assign_neighbors_line(
  prev_list: List(process.Subject(WorkerMsg)),
  remaining: List(process.Subject(WorkerMsg)),
) -> Nil {
  case remaining {
    [] -> Nil
    [current, ..rest] -> {
      case rest {
        [] -> {
          // Last node, neighbors = prev_list (may be [] or [p])
          actor.send(current, messages.AssignNeighbors(prev_list))
          assign_neighbors_line([current], rest)
        }
        [next, ..] -> {
          // Middle or first node: neighbors = prev_list + [next]
          case prev_list {
            [] -> {
              let neighbors = [next]
              actor.send(current, messages.AssignNeighbors(neighbors))
            }
            [p] -> {
              let neighbors = [p, next]
              actor.send(current, messages.AssignNeighbors(neighbors))
            }
            _ -> {
              let neighbors = [next]
              actor.send(current, messages.AssignNeighbors(neighbors))
            }
          }
          assign_neighbors_line([current], rest)
        }
      }
    }
  }
}

// Compute smallest integer side such that side^3 >= n
fn cube_side_loop(s: Int, n: Int) -> Int {
  case s * s * s >= n {
    True -> s
    False -> cube_side_loop(s + 1, n)
  }
}

fn cube_side(n: Int) -> Int {
  cube_side_loop(1, n)
}

fn assign_neighbors_3d(
  all: List(process.Subject(WorkerMsg)),
  side: Int,
  i: Int,
  remaining: List(process.Subject(WorkerMsg)),
) -> Nil {
  case remaining {
    [] -> Nil
    [current, ..rest] -> {
      // Compute coordinates from index i: x = i % side, y = (i / side) % side, z = i / (side * side)
      let x = i % side
      let i_div_side = i / side
      let y = i_div_side % side
      let side_sq = side * side
      let z = i / side_sq

      // Build neighbor coordinate offsets for 6-directional adjacency
      let candidates = [
        #(x - 1, y, z),
        #(x + 1, y, z),
        #(x, y - 1, z),
        #(x, y + 1, z),
        #(x, y, z - 1),
        #(x, y, z + 1),
      ]

      // Filter valid coordinates within [0, side-1]
      let valid =
        list.filter(candidates, fn(coord) {
          let #(cx, cy, cz) = coord
          cx >= 0 && cx < side && cy >= 0 && cy < side && cz >= 0 && cz < side
        })

      // Map valid coords to subjects and collect neighbors
      let neighbors =
        valid
        |> list.map(fn(coord) {
          let #(cx, cy, cz) = coord
          let target_idx = idx_of_3d(cx, cy, cz, side)
          let tail = list.drop(all, target_idx)
          case list.first(tail) {
            Ok(s) -> s
            Error(_) -> current
          }
        })

      actor.send(current, messages.AssignNeighbors(neighbors))
      assign_neighbors_3d(all, side, i + 1, rest)
    }
  }
}

fn idx_of_3d(x: Int, y: Int, z: Int, side: Int) -> Int {
  let y_side = y * side
  let z_side_sq = z * side * side
  x + y_side + z_side_sq
}
