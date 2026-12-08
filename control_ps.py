#!/usr/bin/env python3
"""
IP2I Tracker Upgrade Lab CAEN HV Controler


The script aims to show the user how to work with the CAEN HW Wrapper library in Python.
"""

__author__ = 'Arnab Purohit'
__copyright__ = 'Copyright (C) 2024 CAEN SpA'
__license__ = 'MIT-0'
# SPDX-License-Identifier: MIT-0
__contact__ = 'https://annuaire.in2p3.fr/8621-11922/arnab-purohit'

from argparse import ArgumentDefaultsHelpFormatter, ArgumentParser
from caen_libs import caenhvwrapper as hv
import paho.mqtt.client as mqtt
from dataclasses import dataclass
import datetime
import threading
import time
import json
import logging

# Configure the logging
logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(levelname)s - %(message)s')

from typing import Union



print('------------------------------------------------------------------------------------')
print(f'CAEN HV Wrapper binding loaded (lib version {hv.lib.sw_release()})')
print('------------------------------------------------------------------------------------')

@dataclass
class Channel(object):
    number: int
    on: bool = False
    vreq: float = 0.0
    ireq: float = 0.0


# ---------------------------------------------------------------------------
# IV scan
#
# The step pattern and timing are deliberately NOT configurable: they are
# fixed to the values GIPHT uses (settings/testConditions.yml on lyocms36),
# so our curves are directly comparable with the reception-test ones and an
# operator cannot mistype a step size while high voltage is on the sensors.
# Only the end point of the ladder is an operator input, because GIPHT itself
# varies it (-350 V naked, -800 V encapsulated).
# ---------------------------------------------------------------------------
IV_FINE_STEP_V = 10.0       # ivNakedFineStepsizeV / ivEncapFineStepsizeV
IV_FINE_RANGE_V = 200.0     # ivNakedFineRangeV / ivEncapFineRangeV
IV_COARSE_STEP_V = 20.0     # ivNakedCoarseStepsizeV / ivEncapCoarseStepsizeV
IV_SETTLING_S = 1.0         # ivSettlingTimeMs: 1000
IV_READOUTS = 3             # ivPsReadoutsN: 3
IV_VMAX_LIMIT_V = 800.0     # refuse anything beyond GIPHT's own maximum


def iv_ladder(vmax):
    """GIPHT's ladder: fine steps to 200 V, then coarse steps out to vmax.

    Returns POSITIVE magnitudes.  A CAEN channel takes V0Set as a magnitude
    and applies the board's own polarity itself, so a negative setpoint comes
    back as "CAENHV_SetChParam failed: Value out of range".  The dashboard
    still offers the bias as -350/-600/-800 V, which is the physical sign and
    matches GIPHT; the magnitude is what goes on the wire.

    The sign given is ignored, and the ladder always ends exactly on vmax so
    the last rung is the requested bias.
    """
    vmax = abs(float(vmax))
    if vmax > IV_VMAX_LIMIT_V:
        raise ValueError("vmax %.1f V is beyond the %.1f V limit"
                         % (vmax, IV_VMAX_LIMIT_V))
    if vmax < IV_FINE_STEP_V:
        raise ValueError("vmax %.1f V is smaller than one fine step" % vmax)

    # Stepped by index rather than by accumulation, so no float drift creeps
    # into the setpoints actually written to the crate.
    steps = []
    fine_end = min(IV_FINE_RANGE_V, vmax)
    i = 0
    while i * IV_FINE_STEP_V <= fine_end + 1e-9:
        steps.append(round(i * IV_FINE_STEP_V, 3))
        i += 1
    i = 1
    while IV_FINE_RANGE_V + i * IV_COARSE_STEP_V <= vmax + 1e-9:
        steps.append(round(IV_FINE_RANGE_V + i * IV_COARSE_STEP_V, 3))
        i += 1
    if steps[-1] != vmax:
        steps.append(vmax)
    return steps



class PowerSupply(object):
    def __init__(self, name: str, device, n_channels: int = 1):
        self.slots = device.get_crate_map()
        self.comm_list = device.get_exec_comm_list()
        print('EXEC_COMM_LIST', self.comm_list)
        self.device = device
        self.sys_props = device.get_sys_prop_list()
        self.channels = [Channel(i) for i in range(n_channels)]
        self.name = name
        self.client = None            # set by run(), used to publish IV points
        self._iv_thread = None
        self._iv_abort = threading.Event()

    # -- IV scan ----------------------------------------------------------
    def _iv_publish(self, suffix, payload):
        if self.client is not None:
            self.client.publish("/{}/iv/{}".format(self.name, suffix),
                                json.dumps(payload))

    def iv_running(self):
        return self._iv_thread is not None and self._iv_thread.is_alive()

    def start_iv_scan(self, message):
        """Kick off a scan in its own thread.

        It MUST NOT run on the paho callback thread: that thread is also what
        delivers /cmd messages, so a scan running there would make the abort
        command undeliverable for the whole ramp -- the one moment an operator
        is most likely to need it.
        """
        if self.iv_running():
            self._iv_publish("state", {"state": "rejected",
                                       "reason": "a scan is already running"})
            return

        try:
            request = json.loads(message)
            vmax = request["vmax"]
            channels = request["channels"]
            if not channels:
                raise ValueError("no channels selected")
            selected = [{"slot": int(c["slot"]), "channel": int(c["channel"]),
                         "module": str(c.get("module", ""))} for c in channels]
            ladder = iv_ladder(vmax)
        except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            self._iv_publish("state", {"state": "rejected", "reason": str(exc)})
            logging.error("IV scan rejected: %s", exc)
            return

        self._iv_abort.clear()
        self._iv_thread = threading.Thread(
            target=self._iv_worker, args=(selected, ladder), daemon=True)
        self._iv_thread.start()

    def abort_iv_scan(self):
        if not self.iv_running():
            self._iv_publish("state", {"state": "idle", "reason": "no scan running"})
            return
        logging.warning("IV scan abort requested")
        self._iv_abort.set()

    def _iv_worker(self, selected, ladder):
        def now():
            return datetime.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

        started = now()
        self._iv_publish("state", {
            "state": "running", "start": started, "rungs": len(ladder),
            "vmax": ladder[-1], "channels": selected,
        })
        logging.info("IV scan: %d rungs to %.1f V on %d channel(s)",
                     len(ladder), ladder[-1], len(selected))

        aborted = False
        failed = None
        try:
            # Compliance and trip are left exactly as dcs.yaml configured them;
            # the scan deliberately does not touch I0Set or Trip.
            for entry in selected:
                self.device.set_ch_param(entry["slot"], [entry["channel"]], "V0Set", 0.0)
                self.device.set_ch_param(entry["slot"], [entry["channel"]], "Pw", 1)

            for index, voltage in enumerate(ladder):
                if self._iv_abort.is_set():
                    aborted = True
                    break
                for entry in selected:
                    self.device.set_ch_param(entry["slot"], [entry["channel"]],
                                             "V0Set", float(voltage))

                # Wait GIPHT's settling time, but in slices so an abort during
                # the wait is acted on promptly instead of a second later.
                if self._iv_abort.wait(timeout=IV_SETTLING_S):
                    aborted = True
                    break

                points = []
                for entry in selected:
                    vmon = imon = None
                    for _ in range(IV_READOUTS):
                        vmon = self.device.get_ch_param(
                            entry["slot"], [entry["channel"]], "VMon")[0]
                        imon = self.device.get_ch_param(
                            entry["slot"], [entry["channel"]], "IMon")[0]
                    points.append({
                        "slot": entry["slot"], "channel": entry["channel"],
                        "module": entry["module"], "setpoint": voltage,
                        "voltage": vmon,
                        # IMon is microampere; publish nanoampere, the unit
                        # POTATO's IV files use.
                        "current_na": None if imon is None else imon * 1e3,
                        "timestamp": now(),
                    })
                self._iv_publish("point", {"index": index, "points": points})
                self._iv_publish("progress", {
                    "index": index, "total": len(ladder),
                    "percent": int(round(100.0 * (index + 1) / len(ladder))),
                    "setpoint": voltage,
                })
        except Exception as exc:                      # noqa: BLE001
            failed = str(exc)
            logging.exception("IV scan failed")
        finally:
            # Always bring the bias back down, on success, abort or error.
            # Pw is left as it is so the operator keeps control of the channel.
            for entry in selected:
                try:
                    self.device.set_ch_param(entry["slot"], [entry["channel"]],
                                             "V0Set", 0.0)
                except Exception:                     # noqa: BLE001
                    logging.exception("could not ramp slot %s channel %s back to 0 V",
                                      entry["slot"], entry["channel"])

        # One final state message, and it has to tell the truth: publishing
        # "error" and then an unconditional "done" left a scan that failed on
        # the very first setpoint reading as "done" on the dashboard.
        state = "error" if failed else ("aborted" if aborted else "done")
        payload = {
            "state": state, "start": started, "stop": now(),
            "vmax": ladder[-1], "channels": selected,
        }
        if failed:
            payload["reason"] = failed
        self._iv_publish("state", payload)
        logging.info("IV scan %s%s", state, (": %s" % failed) if failed else "")

    def command(self, topic: str, message: Union[bytes, float, int]) -> None:
        for count, value in enumerate(topic.split("/")):
            if count==1 and value != None: device_name = value
            if count==2 and value != None: cmd = value
            if count==3 and value != None: command = value
            if count==4 and value != None: slot = int(value)
            if count==5 and value != None: channel = int(value)

        #device_name, cmd, command, slot, channel = topic.split("/")[1:]
        if cmd != "cmd":
            raise ValueError("command messages should be of the form /device_name/cmd/#")
        commands = ["switch", "setv", "switchall", "setmc", "setgrp", "setrus", "setrds", "setrus_old", "setrds_old", "settrip", "reset_intlck", "reinit", "ivscan", "ivabort"]
        if device_name != self.name:
            raise ValueError("wrong hv! ", device_name, self.name)
        message = message.decode("utf-8")
        # Handled before anything else: these two take no slot/channel in the
        # topic, and ivabort must get through while a scan holds the hardware.
        if command == "ivabort":
            self.abort_iv_scan()
            return
        elif command == "ivscan":
            self.start_iv_scan(message)
            return
        if command == "switch":
            if message == "on":
                self.device.set_ch_param(slot, [channel], "Pw", 1)
            elif message == "off":
                self.device.set_ch_param(slot, [channel], "Pw", 0)
            else:
                msg = "can only switch on or off"
                raise ValueError(msg)
        elif command == "setv":
            if message != '' and message != None:
                self.device.set_ch_param(slot, [channel], "V0Set", float(message))
        elif command == "setmc":
            if message != '' and message != None:
                self.device.set_ch_param(slot, [channel], "I0Set", float(message))
        
        #elif command == "setgrp":
        #    slots = self.device.get_crate_map()
        #    logging.debug(f'This is a debug message {message}')
        #    #print(message)
        #    if message == '' or message == None:
        #        return 0
        #    #input_cfg = json.loads(message.decode('utf-8'))
        #    input_cfg = json.loads(message)
        #    n_modules = int(input_cfg['nModules'])
        #    for islot in range(n_modules):
        #        module_name = f"module{islot+1}"
        #        module_num = int(input_cfg[module_name]['slot'])
        #        logging.debug(f'This is a debug message for Slots:{slots[module_num]}')            
        #        if slots[module_num] is None:
        #            continue
        #        # Extract the number of channels for this module
        #        n_channels = int(input_cfg[module_name]['nChannels'])
        #        for channel in range(n_channels):
        #            channel_key = f"Channel{channel}"
        #            channel_cfg = input_cfg[module_name][channel_key]
        #            for param in channel_cfg["params"].keys():
        #                #device.set_ch_param(module_num, channel, param, channel_cfg[param])
        #                channel_num = int(channel_cfg["Channel"])
        #                logging.debug('This is a debug message for Param'+param)
        #                self.device.set_ch_param(module_num, [channel_num], param, float(channel_cfg["params"][param]))
        
        elif command == "setgrp":
            if message == '' or message is None:
                return 0
                
            try:
                input_cfg = json.loads(message)
            except json.JSONDecodeError as e:
                print(f"Failed to parse JSON: {e}")
                return 0

            # Extract global settings
            global_settings = input_cfg.get('global', {})
            hv_global = global_settings.get('hv', {})
            lv_global = global_settings.get('lv', {})
            logging.debug(f'This is a debug message {global_settings}')
            # Iterate over each channel
            channels = input_cfg.get('channels', {})
            for channel_id, channel_cfg in channels.items():
                hv_cfg = channel_cfg.get('hv', {})
                lv_cfg = channel_cfg.get('lv', {})

                hv_board = hv_cfg.get('board') # -1 before as the yaml file had slot numbers between 1-16
                hv_channel = hv_cfg.get('chan')
                lv_board = lv_cfg.get('board') # -1 before as the yaml file had slot numbers between 1-16
                lv_channel = lv_cfg.get('chan')
                logging.debug(f"Channel {channel_id}: HV Board: {hv_board}, HV Channel: {hv_channel}, LV Board: {lv_board}, LV Channel: {lv_channel}")
                # Apply global settings to HV channel
                for param, value in hv_global.items():
                    try:
                        logging.debug(f"This is the parameter {param} with value {value}")
                        
                        if param == "imRange" or param == "tripMode":
                            # Handle string parameters
                            self.device.set_ch_param(hv_board, [hv_channel], param, value)
                        elif param == 'maxI':
                            try:
                                self.device.set_ch_param(hv_board, [hv_channel], "I0Set", float(value))
                            except:
                                print(value+" is out of range value for I0Set")
                        elif param == 'rampDwnSpeed':
                            try:
                                self.device.set_ch_param(hv_board, [hv_channel], "RDWn", float(value))
                            except:
                                print(value+" is out of range value for RDWn")
                        elif param == 'rampUpSpeed':
                            try:
                                self.device.set_ch_param(hv_board, [hv_channel], "RUp", float(value))
                            except:
                                print(value+" is out of range value for RUp")
                        elif param == 'setV':
                            try:
                                self.device.set_ch_param(hv_board, [hv_channel], "V0Set", float(value))
                            except:
                                print(value+" is out of range value for V0Set")
                        elif param == 'tripTime':
                            try:
                                self.device.set_ch_param(hv_board, [hv_channel], "Trip", float(value))
                            except:
                                print(value+" is out of range value for Trip")
                        else:
                            # For other parameters, try to convert to float, if not possible, use as string
                            try:
                                self.device.set_ch_param(hv_board, [hv_channel], param, float(value))
                            except ValueError:
                                self.device.set_ch_param(hv_board, [hv_channel], param, value)
                    except Exception as e:
                        print(f"Failed to set {param} with value {value} for HV channel {hv_channel} on board {hv_board}: {e}")


                # Apply global settings to LV channel
                for param, value in lv_global.items():
                    try:
                        logging.debug(f"This is the parameter {param} with value {value}")
                        if lv_channel == 0:
                            lv_channel = 3
                        elif lv_channel == 3:
                            lv_channel = 0
                        elif lv_channel == 1:
                            lv_channel = 2
                        elif lv_channel == 2:
                            lv_channel = 1
                        elif lv_channel == 4:
                            lv_channel = 7
                        elif lv_channel == 7:
                            lv_channel = 4
                        elif lv_channel == 5:
                            lv_channel = 6
                        elif lv_channel == 6:
                            lv_channel = 5
                        if param=='maxI':
                            try:
                                self.device.set_ch_param(lv_board, [lv_channel], "I0Set", float(value))
                            except:
                                print(value+" is out of range value for I0Set")
                        elif param=='ovVThr':
                            try:
                                self.device.set_ch_param(lv_board, [lv_channel], "OVVThr", float(value))
                            except:
                                print(value+" is out of range value for OVVThr")
                        elif param=='rampDwnTime':
                            try:
                                self.device.set_ch_param(lv_board, [lv_channel], "RDWn", float(value))
                            except ValueError:
                                try:
                                    self.device.set_ch_param(lv_board, [lv_channel], "RDwTime", float(value))
                                except:
                                    print(value+" is out of range value for RDwTime")
                        elif param=='rampUpTime':
                            try:
                                self.device.set_ch_param(lv_board, [lv_channel], "RUp", float(value))
                            except ValueError:
                                try:
                                    self.device.set_ch_param(lv_board, [lv_channel], "RUpTime", float(value))
                                except:
                                    print(value+" is out of range value for RUpTime")
                        elif param=='setV':
                            try:
                                self.device.set_ch_param(lv_board, [lv_channel], "V0Set", float(value))
                            except:
                                print(value+" is out of range value for V0Set")
                        elif param=='tripTime':
                            try:
                                self.device.set_ch_param(lv_board, [lv_channel], "Trip", float(value))
                            except:
                                print(value+" is out of range value for Trip")
                        elif param=='unVThr':
                            try:
                                self.device.set_ch_param(lv_board, [lv_channel], "UNVThr", float(value))
                            except:
                                print(value+" is out of range value for UNVThr")
                        else:
                            try:
                                self.device.set_ch_param(lv_board, [lv_channel], param, float(value))
                            except:
                                print(value+" is out of range value for "+param)
                    except Exception as e:
                        print(f"Failed to set {param} for LV channel {lv_channel} on board {lv_board}: {e}")

        elif command == "setrus":
            if message == '' or message == None:
                return 0
            try:
                self.device.set_ch_param(slot, [channel], "RUp", float(message))
            except:
                print(value+" is out of range value for RUp")
        elif command == "setrds":
            if message == '' or message == None:
                return 0
            try:
                self.device.set_ch_param(slot, [channel], "RDWn", float(message))
            except:
                print(value+" is out of range value for RDWn")
        elif command == "setrus_old":
            if message == '' or message == None:
                return 0
            try:
                self.device.set_ch_param(slot, [channel], "RUpTime", float(message))
            except:
                print(value+" is out of range value for RUpTime")
        elif command == "setrds_old":
            if message == '' or message == None:
                return 0
            try:
                self.device.set_ch_param(slot, [channel], "RDwTime", float(message))
            except:
                print(value+" is out of range value for RDwTime")
        elif command == "settrip":
            if message == '' or message == None:
                return 0
            logging.debug('This is a debug message for trip message'+message)
            try:
                self.device.set_ch_param(slot, [channel], "Trip", float(message)) 
            except:
                print(value+" is out of range value for Trip")
        elif command == "reset_intlck":
            if message == '' or message == None:
                return 0
            if message == "reset":
                self.device.exec_comm("ClearAlarm")
        elif command == "reinit" and not self.device:
            if message == '' or message == None:
                return 0
            if message == "reinitialize":
                config_file = os.path.join(os.path.dirname(__file__), "config.json")
                with open(config_file, "r") as file:
                    config = json.load(file)    
                with hv.Device.open(hv.SystemType[config['systemtype']], hv.LinkType[config['linktype']], config['arg'], config['username'], config['password']) as device:
                    my_device = self.__init__(device_name, device)
                    run(my_device, mqtt_host)

        elif command == "switchall":
            if message == "on":
                slots = self.device.get_crate_map()
                for slot, board in enumerate(slots):
                    if board is None:
                        continue
                    for ch in range(board.n_channel):
                        self.device.set_ch_param(slot, [ch], "Pw", 1)
            elif message == "off":
                slots = self.device.get_crate_map()
                for slot, board in enumerate(slots):
                    if board is None:
                        continue
                    for ch in range(board.n_channel):
                        self.device.set_ch_param(slot, [ch], "Pw", 0)
            else:
                msg = "can only switch on or off"
                raise ValueError(msg)            
        else:
            raise ValueError("only possible commands are", commands)
            print("only possible commands are", commands)

    def status(self):
        status_channels = []
        slots = self.device.get_crate_map()
        for slot, board in enumerate(slots):
            #if board is None:
            #    continue
            #for ch in range(board.n_channel):
            for ch in range(12):
                #ch_params = self.device.get_ch_param_info(slot, ch)
                #for param_name in ch_params:
                #    param_prop = self.device.get_ch_param_prop(slot, ch, param_name)
                #    print('CH_PARAM', slot, ch, param_name, param_prop.type.name)
                #    if param_prop.mode != hv.ParamMode.WRONLY:
                #        param_value = device.get_ch_param(slot, [ch], param_name)
                if board is None or ch >= board.n_channel:
                    
                    status_channels.append(
                        {
                            "slot": int(slot),
                            "number": int(ch),
                            "on": int(0),  # issue with bools in telegraf/influxdb
                            "vreq": -999,
                            "vset": -999,
                            "iset": -999,
                            "ireq": -999,
                            "status": -999
                        }
                    )
                elif ch < board.n_channel:
                    status_channels.append(
                        {
                            "slot": int(slot),
                            "number": int(ch),
                            "on": int(self.device.get_ch_param(slot, [ch], "Pw")[0]),  # issue with bools in telegraf/influxdb
                            "vreq": self.device.get_ch_param(slot, [ch], "VMon")[0],
                            "vset": self.device.get_ch_param(slot, [ch], "V0Set")[0],
                            "iset": self.device.get_ch_param(slot, [ch], "I0Set")[0],
                            "ireq": self.device.get_ch_param(slot, [ch], "IMon")[0],
                            "status": self.device.get_ch_param(slot, [ch], "Status")[0]
                        }
                    )
        return status_channels

"""
with hv.Device.open(hv.SystemType[args.systemtype], hv.LinkType[args.linktype], args.arg, args.username, args.password) as device:

    slots = device.get_crate_map()  # initialize internal stuff

    comm_list = device.get_exec_comm_list()
    print('EXEC_COMM_LIST', comm_list)

    sys_props = device.get_sys_prop_list()

    for prop_name in sys_props:
        prop_info = device.get_sys_prop_info(prop_name)
        print('SYSPROP', prop_name, prop_info.type.name)
        if prop_info.mode != hv.SysPropMode.WRONLY:
            prop_value = device.get_sys_prop(prop_name)
            print('VALUE', prop_value)
            device.subscribe_system_params([prop_name])

    for slot, board in enumerate(slots):
        if board is None:
            continue
        bd_params = device.get_bd_param_info(slot)
        for param_name in bd_params:
            param_prop = device.get_bd_param_prop(slot, param_name)
            print('BD_PARAM', slot, param_name, param_prop.type.name)
            if param_prop.mode != hv.ParamMode.WRONLY:
                param_value = device.get_bd_param([slot], param_name)
                print('VALUE', param_value)
                device.subscribe_board_params(slot, [param_name])
        for ch in range(board.n_channel):
            ch_params = device.get_ch_param_info(slot, ch)
            for param_name in ch_params:
                param_prop = device.get_ch_param_prop(slot, ch, param_name)
                print('CH_PARAM', slot, ch, param_name, param_prop.type.name)
                if param_prop.mode != hv.ParamMode.WRONLY:
                    param_value = device.get_ch_param(slot, [ch], param_name)
                    print('VALUE', param_value)
                    device.subscribe_channel_params(slot, ch, [param_name])

    # Listen for events
    for _ in range(10):
        evt_list, _ = device.get_event_data()
        for evt in evt_list:
            print(evt)

    device.set_ch_param(1, [0], "Pw", 1)
"""

def on_connect(client, userdata, flags, rc):
    # Subscribing in on_connect() means that if we lose the connection and
    # reconnect then subscriptions will be renewed.
    client.subscribe(f"/{client.device.name}/cmd/#")


def on_message(client, userdata, msg):
    print("recv", msg.topic, msg.payload)
    client.device.command(msg.topic, msg.payload)


def run(device, mqtt_host):
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    client.device = device
    device.client = client      # lets the IV scan thread publish its points
    client.connect(mqtt_host, 1883, 60)
    client.loop_start()
    
    while 1:
        client.publish("/{}/status".format(device.name), json.dumps(device.status()))
        time.sleep(1)
    time.sleep(1)
    
    '''
    while True:
        status_channels = device.status()  # Get the list of channels
        for channel in status_channels:    # Iterate over each channel
            payload = json.dumps(channel)  # Serialize each channel as JSON
            print(payload)
            client.publish("/{}/status".format(device.name), payload)
            time.sleep(0.1)  # Small delay to avoid flooding the broker
            
        time.sleep(1)  # Wait before the next batch
    '''
    client.disconnect()
    client.loop_stop()


if __name__ == "__main__":
    import sys
    import os
    # Parse arguments
    #parser = ArgumentParser(
    #    description=__doc__,
    #    formatter_class=ArgumentDefaultsHelpFormatter,
    #)
    
    # Shared parser for subcommands
    #parser.add_argument('-mqtt', '--mqtt_host', type=str, help='Mosquitto Host Name', required=True, default='mosquitto')
    #parser.add_argument('-d', '--device_name', type=str, help='Device Name', required=True, default='SY4527')
    
    #args = parser.parse_args()
    device_name, mqtt_host = sys.argv[1:]
    config_file = os.path.join(os.path.dirname(__file__), "config.json")
    with open(config_file, "r") as file:
        config = json.load(file)    

    #mqtt_host = args.mqtt_host
    #device_name = args.device_name
    with hv.Device.open(hv.SystemType[config['systemtype']], hv.LinkType[config['linktype']], config['arg'], config['username'], config['password']) as device:
        my_device = PowerSupply(device_name, device)
        run(my_device, mqtt_host)
        #device.set_ch_param(1, [0], "Pw", 0)
