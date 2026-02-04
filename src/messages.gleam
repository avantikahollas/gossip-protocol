import gleam/erlang/process

pub type BossMsg {
  Start(boss_subject: process.Subject(BossMsg))
  ReceiveAck
}

pub type WorkerMsg {
  AssignNeighbors(neighbors: List(process.Subject(WorkerMsg)))
  AppendNeighbors(neighbors: List(process.Subject(WorkerMsg)))
  Gossip
  PushSum(s: Float, w: Float)
  Terminate
}
