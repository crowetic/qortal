# How to build a testnet

## Create testnet blockchain config

- The simplest option is to use the testchain.json included in this folder.
- Alternatively, you can create one by copying the mainnet blockchain config `src/main/resources/blockchain.json`
- Insert `"isTestChain": true,` after the opening `{`
- Modify testnet genesis block, feature triggers etc

### Testnet genesis block

- Set `timestamp` to a nearby future value, e.g. 15 mins from 'now'
	This is to give yourself enough time to set up other testnet nodes
- Retain the initial `ISSUE_ASSET` transactions!
- Add `ACCOUNT_FLAGS` transactions with `"andMask": -1, "orMask": 1, "xorMask": 0` to create founders
- Add at least one `REWARD_SHARE` transaction otherwise no-one can mint initial blocks!
	Generate a new reward-share key pair for this testnet only. Never reuse a mainnet minting key.
- Add `ACCOUNT_LEVEL` transactions to set initial level of accounts as needed
- Add `GENESIS` transactions to add QORT/LEGACY_QORA funds to accounts as needed

## Testnet settings

Start with [settings-test.json](settings-test.json) and [testchain.json](testchain.json).
The supplied chain enables AT code validation from the first block. All nodes on
an existing testnet must use that network’s agreed feature heights.

The peer listener accepts network connections. The API accepts only loopback
clients and requires authentication for protected operations. Run administrative
commands locally using the node’s API key. Automatic updates are disabled.
The ARRR wallet is disabled because the TEST3 profile has no configured servers.

## Other nodes

- Copy `testchain.json` and `settings-test.json` to other nodes
- Alternatively, you can run multiple nodes on the same machine by:
	* Copying `settings-test.json` to `settings-test-1.json`
	* Configure different `repositoryPath`
	* Configure use of different ports:
		+ `"apiPort": 22391,`
		+ `"listenPort": 22392,`
		+ `"listenDataPort": 22394,` for QDN (default 62394)

## Starting-up

- Start up at least as many nodes as `minBlockchainPeers` (or adjust this value instead)
- Probably best to perform API call `DELETE /peers/known`
- Add other nodes via API call `POST /peers <peer-hostname-or-IP>`
- Add minting private key to nodes via API call `POST /admin/mintingaccounts <minting-private-key>`
    The keys must have corresponding `REWARD_SHARE` transactions in testnet genesis block
- You must have at least 2 separate minting keys and two separate nodes. Assign one minting key to each node.
- For a single node, use the single-node settings below.
- Wait for genesis block timestamp to pass
- A node should mint block 2 approximately 60 seconds after genesis block timestamp
- Other testnet nodes will sync *as long as there is at least `minBlockchainPeers` peers with an "up-to-date" chain`
- You can also use API call `POST /admin/forcesync <connected-peer-IP-and-port>` on stuck nodes

## Single-node testnet

A single-node testnet is possible with an additional settings, or to more easily start a new testnet.
Just add this setting:
```
"singleNodeTestnet": true
```
This will automatically allow multiple consecutive blocks to be minted, as well as setting minBlockchainPeers to 0.
Remember to put these values back after introducing other nodes.

## Fixed network

To restrict a testnet to a set of private nodes, you can use the "fixed network" feature.
This ensures that the testnet nodes only communicate with each other and not other known peers.
To do this, add the following setting to each testnet node, substituting the IP addresses:
```
"fixedNetwork": [
  "192.168.0.101:62392",
  "192.168.0.102:62392",
  "192.168.0.103:62392"
]
```

## Dealing with stuck chain

Maybe your nodes have been offline and no-one has minted a recent testnet block.
Your options are:

- Start a new testnet from scratch
- Fire up your testnet node(s)
- Force one of your nodes to mint by:
	+ Set a debugger breakpoint on Settings.getMinBlockchainPeers()
	+ When breakpoint is hit, change `this.minBlockchainPeers` to zero, then continue
- Once one of your nodes has minted blocks up to 'now', you can use "forcesync" on the other nodes

## Tools

Use `qort -t` or `peer-heights -t` on the node host for the default testnet
API port (62391). If the port differs, set `BASE_URL` to the corresponding
loopback URL, for example `http://127.0.0.1:22391`.

<a name="quick-start"></a>
## Quick start for a new single-node testnet

1. Copy the two template files beside the Core JAR in a separate directory.
2. Set `singleNodeTestnet` to `true` in `settings-test.json`. Choose unused ports for the API, peer traffic and QDN.
3. Set the genesis timestamp and configure a test-only reward share as described above.
4. Run `java -jar qortal.jar settings-test.json` from that directory.
5. Use an authenticated local client to add the corresponding test minting key through `POST /admin/mintingaccounts`. Keep keys out of shell history.
6. Check that the block height increases after the genesis timestamp.
