# Copyright 2026 Nokia  
# Licensed under the BSD 3-Clause License.  
# SPDX-License-Identifier: BSD-3-Clause  
  
'''  
@author: Joerg.Abendroth  
'''

# TELEMETRY_SIEA

The Telemetry SIEA is the core element of the  Secure Information Event Acquisition(SIEA) pipeline. It is the outbound component, that pushes the indicators into the ADI (Auditable Data Infrastructure), but 
it also needs to adapt to the risk tools, if they don't read from the ADI.
Getting a notification via kafka, the SIEA broker(s) read the indicator from the database. There also the tracking of successful delivered indicators is being done.

The SIEA broker needs to adapt when new dashboard or risk tools are integrated. 

# Full Secure Information Event Acquisition Pipeline
```text  
  [KAFKA] --> +-------------------------+ --REST--> +-------------------------+
              | Telemetry-siea-aggregator |          | Telemetry-siea-distributor |
              +-------------------------+          +-------------------------+
                                                             |
                                                          [KAFKA]
                                                             v
                                            +==================================+
                                            ||   Telemetry-siea-siea instances  ||
                                            ||   +------------------------+   ||
                                            ||   | Telemetry-siea-siea      |   ||
                                            ||   +------------------------+   ||
                                            +==================================+
                                                ^                         |
                                                |                         v
                                             [REST]                    [REST]

                         +------------+
                         |   mydb     |<---- read/write ---- Telemetry-siea-distributor
                         |  database  |<---- read/write ---- Telemetry-siea-siea
                         +------------+
```

## Requirements

- Linux and Python 3
- Access to a Kafka broker and the destination REST services

From the project root, create a virtual environment and install dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```


## Run / Usage

First edit the [configuration]. If you plan to have several outbound connections, you can create several configuration files. Example for SIEA express (ADI connection) and 
SIEA normal, is given.

The SIEA instances are started first by

```bash
bash ./run_siea_express.sh
```
and/or
```bash
bash ./run_siea_normal.sh
```


## Configuration

Edit `cfg/controller4siea_*.cfg` for your environment, by replacing the sample values. In particular:
1. Set the database parameters 
2. Set the additional urls, such as the ADI or the risk tool REST endpoints, 

For express operation, set `SIEA_PrivateKey`, `SIEA_PublicKey`, and `SIEA_UserId`
to the provisioned ADI identity values. Keep the private key out of Git: copy
`cfg/controller4siea_express.cfg` to `cfg/controller4siea_express.local.cfg`,
restrict the copy's permissions (for example, `chmod 600` on Linux), and edit
the copy. Start it with:

```bash
python3 -u Main.py --trace INFO --log ./logs/controller4siea_express.log --cfg ./cfg/controller4siea_express.local.cfg --name siea_express
```

The supplied express script uses the tracked configuration
instead, so it must be adjusted locally to use the copy if desired.

###  Database
The  SIEA broker communicates with the distributor by kafka and database. 




## Project status

This project was developed within the TELEMETRY EU project, see https://telemetry-project.eu/ for more information. 


## License

This project is under the BSD License, see License for details.
