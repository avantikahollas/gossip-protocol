import gleam/erlang/process
import gleam/float
import gleam/int
import gleam/io
import gleam/list
import gleam/otp/actor
import messages.{
  type BossMsg, type WorkerMsg, AssignNeighbors, Gossip, PushSum, ReceiveAck,
  Terminate, AppendNeighbors
}

pub type WorkerState {
  WorkerState(
    neighbors: List(process.Subject(WorkerMsg)),
    boss_subject: process.Subject(BossMsg),
    rumor_count: Int,
    s: Float,
    w: Float,
    prev_ratio: Float,
    convergence_count: Int,
  )
}

pub fn handle(
  state: WorkerState,
  msg: WorkerMsg,
) -> actor.Next(WorkerState, WorkerMsg) {
  case msg {
    AssignNeighbors(neighbors) -> {
      //Update neighbors list in state
      // echo neighbors
      let state =
        WorkerState(
          neighbors,
          state.boss_subject,
          state.rumor_count,
          state.s,
          state.w,
          state.prev_ratio,
          state.convergence_count,
        )
      actor.continue(state)
    }

    AppendNeighbors(neighbors) -> {
      //Update neighbors list in state
      // echo neighbors
      let state =
        WorkerState(
          list.append(state.neighbors, neighbors),
          state.boss_subject,
          state.rumor_count,
          state.s,
          state.w,
          state.prev_ratio,
          state.convergence_count,
        )
      actor.continue(state)
    } 

    Gossip -> {
      let rumor_count = state.rumor_count + 1
      case rumor_count == 10 {
        True -> {
          // Notify boss that this worker has finished
          actor.send(state.boss_subject, ReceiveAck)
          //Send another gossip to a random neighbor before stopping
          let total = list.length(state.neighbors)
          case total {
            0 -> Nil
            _ -> {
              let idx = int.random(total)
              let tail = list.drop(state.neighbors, idx)
              case list.first(tail) {
                Ok(neighbor_subject) -> {
                  actor.send(neighbor_subject, Gossip)
                }
                Error(_) -> {
                  io.println(
                    "Failed to pick a neighbor at index " <> int.to_string(idx),
                  )
                }
              }
            }
          }
          actor.continue(WorkerState(
            state.neighbors,
            state.boss_subject,
            rumor_count,
            state.s,
            state.w,
            state.prev_ratio,
            state.convergence_count,
          ))
        }
        False -> {
          // Continue gossiping to a random neighbor
          let total = list.length(state.neighbors)
          let idx = int.random(total)
          let tail = list.drop(state.neighbors, idx)
          case list.first(tail) {
            Ok(neighbor_subject) -> {
              actor.send(neighbor_subject, Gossip)
              actor.continue(WorkerState(
                state.neighbors,
                state.boss_subject,
                rumor_count,
                state.s,
                state.w,
                state.prev_ratio,
                state.convergence_count,
              ))
            }
            Error(_) -> {
              io.println(
                "Failed to pick a neighbor at index " <> int.to_string(idx),
              )
              actor.continue(WorkerState(
                state.neighbors,
                state.boss_subject,
                rumor_count,
                state.s,
                state.w,
                state.prev_ratio,
                state.convergence_count,
              ))
            }
          }
        }
      }
      actor.continue(WorkerState(
        state.neighbors,
        state.boss_subject,
        rumor_count,
        state.s,
        state.w,
        state.prev_ratio,
        state.convergence_count,
      ))
    }
    PushSum(s, w) -> {
      let new_s = state.s +. s
      let new_w = state.w +. w

      // io.println("Worker received PushSum: s=" <> float.to_string(new_s) <> ", w=" <> float.to_string(new_w) <> ", ratio=" <> float.to_string(new_s /. new_w))

      //Pick a random neighbor and send half of (s,w)
      let total = list.length(state.neighbors)
      case total {
        0 -> Nil
        _ -> {
          let idx = int.random(total)
          let tail = list.drop(state.neighbors, idx)
          case list.first(tail) {
            Ok(neighbor_subject) -> {
              actor.send(neighbor_subject, PushSum(new_s /. 2.0, new_w /. 2.0))
            }
            Error(_) -> {
              io.println(
                "Failed to pick a neighbor at index " <> int.to_string(idx),
              )
            }
          }
        }
      }

      let current_ratio = new_s /. new_w
      // Check for convergence (if the ratio change is less than 1e-10 for 3 consecutive times)
      let convergence_count = case
        float.absolute_value(current_ratio -. state.prev_ratio) <. 1.0e-10
      {
        True -> state.convergence_count + 1
        False -> 0
      }
      let new_state =
        WorkerState(
          state.neighbors,
          state.boss_subject,
          state.rumor_count,
          new_s /. 2.0,
          new_w /. 2.0,
          current_ratio,
          convergence_count,
        )
      case convergence_count >= 3 {
        True -> {
          // Notify boss that this worker has finished
          actor.send(state.boss_subject, ReceiveAck)
          //Pick another random neighbor and send half of (s,w)
          let total = list.length(new_state.neighbors)
          case total {
            0 -> Nil
            _ -> {
              let idx = int.random(total)
              let tail = list.drop(new_state.neighbors, idx)
              case list.first(tail) {
                Ok(neighbor_subject) -> {
                  actor.send(
                    neighbor_subject,
                    PushSum(new_state.s /. 2.0, new_state.w /. 2.0),
                  )
                }
                Error(_) -> {
                  io.println(
                    "Failed to pick a neighbor at index " <> int.to_string(idx),
                  )
                }
              }
            }
          }
          actor.continue(WorkerState(
            new_state.neighbors,
            new_state.boss_subject,
            new_state.rumor_count,
            new_state.s /. 2.0,
            new_state.w /. 2.0,
            new_state.prev_ratio,
            new_state.convergence_count,
          ))
        }
        False -> actor.continue(new_state)
      }
      actor.continue(new_state)
    }
    Terminate -> {
      //Send another gossip to a random neighbor before stopping
          let total = list.length(state.neighbors)
          case total {
            0 -> Nil
            _ -> {
              let idx = int.random(total)
              let tail = list.drop(state.neighbors, idx)
              case list.first(tail) {
                Ok(neighbor_subject) -> {
                  actor.send(neighbor_subject, Gossip)
                }
                Error(_) -> {
                  io.println(
                    "Failed to pick a neighbor at index " <> int.to_string(idx),
                  )
                }
              }
            }
          }
      actor.stop()
    }
  }
}
