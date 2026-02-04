## Team members:
Anushri Neramballi Raghavendra (UF ID: 38155612)
Avantika Holla Sathyanarayana (UF ID: 25363524)

## Program Structure: 
The boss actor manages the overall coordination and system state. It initializes the system by creating a number of worker actors equal to num_nodes. Based on the chosen topology, it calculates the neighbor set for each node and updates the state of corresponding worker actors by sending out an AssignNeighbors message to each actor. Once the topology is constructed, the boss selects a random worker and initiates the protocol. If the algorithm is Gossip, it sends a Gossip message, and if the algorithm is Push-Sum, it sends a PushSum message. The supported topologies are Line, Full, 3D Grid, and Imperfect 3D Grid.

### Gossip Protocol
For each worker:
1.⁠ ⁠Receive Gossip:
  - When a gossip message is received, the worker increments its rumor count.

2.⁠ ⁠Spread Gossip:
  - If the rumor count is less than 10, the worker selects a random neighbor and forwards the gossip.
  - When the rumor count reaches 10, the worker sends a ReceiveAck message to the boss actor.

3.⁠ ⁠Termination/Convergence Condition:
  - When the boss has received acknowledgments from all workers (i.e., all have heard the rumor 10 times), it terminates all the workers.

### Push-Sum Protocol
For each worker:
1.⁠ ⁠State:
  - Each actor maintains a pair of values (s, w). Initially, s is set to the actor’s unique value (e.g., its ID), and w = 1.

2.⁠ ⁠Receive Message:
  - Upon receiving a message (s_msg, w_msg):
  - Add the received values to its own:
      s = s + s_msg
      w = w + w_msg

3.⁠ ⁠Send Message:
  - Select a random neighbor and send it a message (s/2, w/2). Retain the other half (s/2, w/2) locally.

4.⁠ ⁠Sum Estimate:
  - At any moment, the actor’s estimate is the ratio:
    estimate = s / w.

5.⁠ ⁠Termination/Convergence Condition:
  - If the ratio s/w does not change by more than 10^-10 for three consecutive rounds, the actor terminates and send an acknowledgement to actor indicating convergence.


## What works
•⁠  ⁠Actor-based simulation using Gleam.
•⁠  ⁠Topologies implemented:
  - Full
  - Line
  - 3D Grid
  - Imperfect 3D Grid
•⁠  ⁠Algorithms implemented:
  - Gossip — rumor spreading until all nodes have heard the rumor
  - Push-Sum — distributed averaging algorithm used to estimate global sums
•⁠  ⁠Simple logging from the Boss: prints topology, algorithm, and total time taken (in milliseconds)