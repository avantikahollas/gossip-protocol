import argv
import boss
import gleam/erlang/process
import gleam/float
import gleam/int
import gleam/io
import gleam/otp/actor
import gleam/result
import gleam/time/timestamp
import messages.{Start}

pub fn main() -> Nil {
  case argv.load().arguments {
    [num_nodes_str, topology_str, algorithm_str, failure_prob_str] -> {
      let num_nodes = int.parse(num_nodes_str)
      case num_nodes {
        Ok(n) if n > 0 -> {
          case parse_topology(topology_str) {
            Ok(topology) -> {
              io.println(
                "Starting Gossip with "
                <> int.to_string(n)
                <> " nodes on "
                <> topology
                <> " topology",
              )
              let boss_state =
                boss.BossState(
                  topology,
                  algorithm_str,
                  n,
                  [],
                  0,
                  float.parse(failure_prob_str) |> result.unwrap(0.0),
                  timestamp.system_time(),
                )
              let assert Ok(boss_actor) =
                actor.new(boss_state)
                |> actor.on_message(boss.handle)
                |> actor.start()
              let boss_subject = boss_actor.data
              actor.send(boss_subject, Start(boss_subject))
              wait(boss_actor.pid)
            }
            Error(e) -> io.println(e)
          }
        }
        _ -> io.println("Invalid number of nodes: " <> num_nodes_str)
      }
    }
    _ -> io.println("Usage: program <num_nodes> <topology> <algorithm>")
  }
}

/// Parse topology from string
pub fn parse_topology(topology_str: String) -> Result(String, String) {
  case topology_str {
    "full" -> Ok("Full")
    "3D" -> Ok("ThreeDGrid")
    "line" -> Ok("Line")
    "imp3D" -> Ok("ImperfectThreeDGrid")
    _ -> Error("Invalid topology: " <> topology_str)
  }
}

pub fn wait(boss_pid: process.Pid) -> Nil {
  case process.is_alive(boss_pid) {
    True -> {
      wait(boss_pid)
    }
    False -> {
      io.println("Boss has terminated. Exiting program.")
    }
  }
}
