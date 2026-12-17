# Copyright 2026 Nokia
# Licensed under the BSD 3-Clause License.
# SPDX-License-Identifier: BSD-3-Clause

'''
@author: Joerg.Abendroth
@author: norbert.goetze
'''


from Threads.Timer import Timer
from Interface.Get import Get
from Interface.Post import Post
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
import pandas as pd
import time
import json
import numpy as np
import sys, os

import sqlalchemy as alchemy
from sqlalchemy.dialects import mysql
from sqlalchemy import event as alchemy_event

import base64

from Utils.CommandLine import prepare_logging
from Classes.ConfigHandler import ConfigHandler

from copy import deepcopy

#import matplotlib.pyplot as plt
#import matplotlib.image as mpImg
import io
#from PIL import Image as pilImg
import pytz



from Interface.adi_lib import API
from Interface.adi_lib import JWT

from Interface.adi_lib import Transaction
from datetime import datetime as dt



class States():
    
    def __init__(self, options):

        self.currentState = 'initializing'
        self.taskStatus = None
        self.currentState = None
        self.previousState = None

        self.consumer = None
        self.producer = None
        self.nextState = None
        
        self.options = options
        
        options_str = ['%20s: %s' % ('--' + key, value) for key, value in options.__dict__.items()]
        
        
        self.log = prepare_logging(self.options)
        
        self.log.info('Options:\n%s' % '\n'.join(options_str))
        
        self.cfg = ConfigHandler()
        
        self.stateDict = {
                          'readConfig'        : self.readConfig,
                          'connect2DB'        : self.connect2DB,
                          'wait'              : self.wait,
                          'steadyState'       : self.steadyState,
                          'transientState1'   : self.transientState1,
                          'transientState2'   : self.transientState2,
                          'transientStateADI' : self.transientStateADI,           
                          }
          
        self.stateMachineCycles = 0

        self.sieaTableName = None
        self.sieaBusyTableName = None
        self.sieaData = None
        self.sieaBusyData = None
        
        #alchemy
        self.url_taskDB = None
        self.old_url = None  
        self.engine = None
        self.connection = None
             
        self.myDtypes = {}
             
        #self.myDtypes['value'] = mysql.DOUBLE
        #self.myDtypes['_window_id'] = mysql.DATETIME(fsp=0)
        #self.myDtypes['REPORT_TIME'] = mysql.DATETIME(fsp=3)
        
        # just in case we are printing dataframes...
        pd.set_option('display.max_columns', None)
        pd.set_option('display.max_rows', None)
        pd.set_option('expand_frame_repr', False)
        
        self.configTimer = None
        self.timerExpired = False
        
        self.headersDict = None
        self.proxyDict = None
        self.restTimeout = None
        
        self.vulnerabilities = None
        
        self.compoundIndicator = None
        self.eventName = None
        

        self.useCase = None
        
        # MySQL column names
        self.UPDATE_TIME = 'update_time'
        self.BUSY_FLAG = 'busy_flag'
        self.EXPRESS_BUSY_FLAG = 'express_busy_flag'
        
        self.SIEA_NAME = 'name'
        self.WINDOW_SIZE = 'window_size'
        self.TASK_ID = 'task_id'
        self.TASK_STATUS = 'task_status'
        self.CURRENT_STATE = 'current_state'
        self.PREVIOUS_STATE = 'previous_state'
        self.TASK_URGENCY = 'task_urgency'
        self.TOPIC = 'topic'
        self.MESSAGE = 'message'
        
        # MySQL values
        self.sieaName = None
        self.windowSize = None
        self.sieaTaskId = None
 
        self.urgency = 'low'
        
        self.sieaUdpateTime = None
        self.sieaUniversalBusyFlag = 'OFF'
        
        self.jobid = None
        
        
        # MySQL data types
        self.myDtypes = {}
        self.myDtypes[self.UPDATE_TIME] = mysql.DATETIME(fsp=0)
        self.myDtypes[self.SIEA_NAME] = mysql.TEXT
        self.myDtypes[self.WINDOW_SIZE] = mysql.INTEGER
        self.myDtypes[self.TASK_ID]= mysql.INTEGER
        self.myDtypes[self.TASK_STATUS] = mysql.TEXT
        self.myDtypes[self.CURRENT_STATE] = mysql.TEXT
        self.myDtypes[self.PREVIOUS_STATE] = mysql.TEXT
        self.myDtypes[self.TASK_URGENCY] = mysql.TEXT
        self.myDtypes[self.TOPIC] = mysql.TEXT
        self.myDtypes[self.MESSAGE] = mysql.TEXT
        self.myDtypes[self.BUSY_FLAG] = mysql.TEXT
        self.myDtypes[self.EXPRESS_BUSY_FLAG] = mysql.TEXT
        
        # self.SIEA_Data = {
        #    "type": "Aggregated Device Anomaly Report",
        #    "value": 0.47,
        #    "severity": "RED",
        #    "timestamp": "2024-11-28 11:57:06",
        #    "subject": "Robot",
        #    "source": "NAD Event", 
        #    "message-count": "xxx: 20",
        #    "location": "FiaB",
        #    "supplementary-details": "area for statistics of RED, ORANGE and YELLOW alerts in chosen sliding window"
        #     }


        # self.SIEA_MetaData_DuT = {
        #         "follow-up-actions": "Check the operation of the DuT (i.e.: the subject)" 
        #         }
        #
        # self.SIEA_MetaData_Net = {
        #         "follow-up-actions": "Check the network"
        #         }
        
        self.SIEA_MetaData = {
                "follow-up-actions": "Check the system"
                }
        
        # ADI
        self.SIEA_PrivateKey = None
        self.SIEA_PublicKey = None
        self.SIEA_UserId = None

        #SIEA REPORT
        self.SIEA_ContextId = None
#################
#################
    
    def printstate(self):
        self.log.info('state = %s' % self.currentState)
        return
    
    def printMessage(self, message):
        self.log.warning('%s (state = %s)' % (message, self.currentState))
        return
    
    def setState(self, state):
        self.currentState = state
    
    def setTimerExpired(self):
        self.timerExpired = True
        
    def clearTimerExpired(self):
        self.timerExpired = False
                             
    def readConfig(self):
        self.printstate()
        error = False
                
        self.configTimer = Timer("configTimer30", 
                                 30, 
                                 self.setTimerExpired)
        self.configTimer.start()
        
        
        if self.options.cfg == None:
            self.log.warning('state: %s --> name and location of config file missing in command line' % self.currentState)
            error = True
            return(error)
        else:
            config = self.cfg.get_config_data(None,self.options.cfg)
            if not isinstance(config, pd.DataFrame):
                error = True
                self.log.warning('state: %s --> config file not found' % self.currentState)
                return(error)
            else:
                for  key, value in self.cfg.myDict.items():
                    newValue = self.cfg.get_config_field(config,key,first=False, wholestring=True)
                    if newValue != []:
                        self.cfg.myDict[key] = newValue
                    else:
                        error = True
                        break
                if error:
                    self.log.warning('state: %s --> config parameter %s missing' % (self.currentState, key))
                    return(error)
                else:
                    if 'AnomalyExpressReport' in self.cfg.myDict[self.cfg.cTopics]:
                        for key in ('SIEA_PrivateKey', 'SIEA_PublicKey', 'SIEA_UserId', 'SIEA_ContextId'):
                            values = self.cfg.get_config_field(config, key, first=False, wholestring=True)
                            if len(values) != 1 or not values[0] or values[0] == 'SET-' + key:
                                self.log.warning('state: %s --> config parameter %s must have one configured value' % (self.currentState, key))
                                return True
                            setattr(self, key, values[0])
                    
                    self.sieaName = self.options.name
                     
                    self.proxyDict = { 
                                      "http"  : self.cfg.myDict[self.cfg.http_proxy][0],
                                      }
        
                    self.headersDict = {
                                    "content-type": self.cfg.myDict[self.cfg.content_type][0],
                                    }
                    
                    self.restTimeout = int(self.cfg.myDict[self.cfg.restTimeout][0])
                     
                    
                    self.printout=True
                    #self.printout=False
                    


                    self.evaluateRisks = Post("evaluate", self.cfg.myDict[self.cfg.evaluateRisks_url][0], 
                                                         self.headersDict,
                                                         self.restTimeout,  
                                                         self.proxyDict,
                                                         self.printout
                                                         )


                    self.reset = Get("reset", self.cfg.myDict[self.cfg.reset_url][0], 
                                                         self.headersDict,
                                                         self.restTimeout,  
                                                         self.proxyDict,
                                                         self.printout
                                                         )


                    self.jobStatus = Get("jobStatus", self.cfg.myDict[self.cfg.jobStatus_url][0], 
                                                         self.headersDict,
                                                         self.restTimeout,  
                                                         self.proxyDict,
                                                         self.printout
                                                         )
                    
                    self.api = API(self.cfg.myDict[self.cfg.api_url][0], "smartqc")

                    try:
                        self.consumer = KafkaConsumer(
                                                      bootstrap_servers=self.cfg.myDict[self.cfg.cServers],
                                                      #client_id=self.cfg.myDict[self.cfg.cClient_id][0],
                                                      auto_offset_reset=self.cfg.myDict[self.cfg.cAuto_offset_reset][0],
                                                      enable_auto_commit=True if self.cfg.myDict[self.cfg.cEnable_auto_commit][0]=='True' else False,
                                                      )
    
                        self.consumer.subscribe(self.cfg.myDict[self.cfg.cTopics])
                        
                        self.producer = KafkaProducer(
                                          bootstrap_servers=self.cfg.myDict[self.cfg.pServers]
                                          )
                    
                    except Exception as ex:
                        self.log.warning('state: %s --> connection to Kafka unsuccessful' % self.currentState)
                        error = True
                        return(error)   

                    self.notes = self.cfg.myDict[self.cfg.notes][0]
                    self.sieaTableName = self.cfg.myDict[self.cfg.sieaTableName][0]
                    self.sieaBusyTableName = self.cfg.myDict[self.cfg.sieaBusyTableName][0]
                    self.dbName = self.cfg.myDict[self.cfg.databaseName][0]
         
                    self.log.info('state: %s --> good config file' % self.currentState)
                    return(error)                  
    
    
    def connect2DB(self):
        # python3.6
        self.url_taskDB = 'mysql://%s:%s@%s:%s/%s' % (
                                                     self.cfg.myDict[self.cfg.account][0],
                                                     self.cfg.myDict[self.cfg.PW][0],
                                                     self.cfg.myDict[self.cfg.hostName][0],
                                                     self.cfg.myDict[self.cfg.hostPort][0],
                                                     self.dbName
                                                     )
            
        #print(self.url_taskDB)
        
        error = self.connectEngine(self.url_taskDB) 
        
        if error:
            # python3.8
            self.url_taskDB = 'mysql+mysqlconnector://%s:%s@%s:%s/%s' % (
                                                         self.cfg.myDict[self.cfg.account][0],
                                                         self.cfg.myDict[self.cfg.PW][0],
                                                         self.cfg.myDict[self.cfg.hostName][0],
                                                         self.cfg.myDict[self.cfg.hostPort][0],
                                                         self.dbName
                                                         )
                
            #print(self.url_taskDB)
            
            error = self.connectEngine(self.url_taskDB) 
        
        if error:
            #self.log.warning('Problem detected when connecting engine to %s!' % (self.url_taskDB))
            self.log.warning('Problem detected when connecting engine to DB!')
        else:
            #self.log.info('Successfully connected engine to %s!' % (self.url_taskDB))
            self.log.info('Successfully connected engine to DB')
        return(error)
    
    
    def wait(self):
        self.printstate()
        self.log.info('state: %s --> waiting for something...' % self.currentState)       
        self.configTimer.startTicking()

    
    def steadyState(self):
        self.currentState = 'steadyState'
        self.printstate()
        self.log.info("state: %s --> listening for new events" % self.currentState)
        #print('machine changed to state %s' % (self.currentState))      
        #time.sleep(5)  
        
        if self.taskStatus != None:                 
            self.update_status()
            
        self.sieaUniversalBusyFlag = 'OFF'
        self.update_busy_flag()   
                 
        pMessage = self.producer.send('SystemStatus', value = bytearray('System in state %s' % self.currentState, "utf8"), partition=0)
        result = pMessage.get(timeout=10)
        self.log.info('%s --> published %s' % (self.currentState, result.topic))
        self.previousState = 'steadyState'
        
        for cMessage in self.consumer:
            #self.log.debug(cMessage)
            self.log.info('\n\n\nmessage with topic %s received' % cMessage.topic)
            self.topic = cMessage.topic
            self.urgency = 'n.a.'
            self.sieaTaskId = 'n.a.'
            
            if self.topic=='ResetEvent':             
                self.taskStatus = 'reset'     
                self.resetRiskAssessment()       
                self.nextState = 'steadyState'
                return
            
            elif self.topic=='AnomalyReport':
                #check message
                #self.log.info(cMessage)
                cMessage_dict = json.loads(cMessage.value)
                
                # required for TELEMETRY_TASK_DB.siea_task_status
                if 'serviceLevel' in cMessage_dict:
                    self.urgency = cMessage_dict['serviceLevel']
                else:
                    self.urgency = 'low'
                    
                if 'SieaTaskId' in cMessage_dict:
                    self.sieaTaskId = cMessage_dict['SieaTaskId']
                else:
                    self.sieaTaskId = 'unknown'            
                
                self.sieaUniversalBusyFlag = 'ON'               
                self.update_busy_flag() 
                
                self.taskStatus = 'assigned'
                self.update_status()
                
                self.compoundIndicator = deepcopy(cMessage_dict)                 
                self.nextState = 'transientState1'
                return

            elif self.topic=='AnomalyExpressReport':
                #check message
                #self.log.info(cMessage)
                cMessage_dict = json.loads(cMessage.value)   
                
                # required for TELEMETRY_TASK_DB.siea_task_status
                if 'serviceLevel' in cMessage_dict:
                    self.urgency = cMessage_dict['serviceLevel']
                else:
                    self.urgency = 'low'
                    
                if 'SieaTaskId' in cMessage_dict:
                    self.sieaTaskId = cMessage_dict['SieaTaskId']
                else:
                    self.sieaTaskId = 'unknown'            
                
                self.sieaUniversalBusyFlag = 'ON'               
                self.update_busy_flag() 
                
                self.taskStatus = 'assigned'
                self.update_status()
                
                self.compoundIndicator = deepcopy(cMessage_dict)       
                self.nextState = 'transientStateADI'
                return
        
        self.log.warning('state %s: we should not be here!' % (self.currentState))
        self.taskStatus = 'steadyStateError'
        self.nextState = 'steadyState'
        return
    
    
    def transientState1(self):
        self.currentState = 'transientState1'
        self.printstate()
        self.log.info("state %s: Contacting Decision Support Tool" % (self.currentState))
        #print('machine changed to state %s' % (self.currentState))
        
        pMessage = self.producer.send('SystemStatus', value = bytearray('System in state %s' % self.currentState, "utf8"), partition=0)
        result = pMessage.get(timeout=10)
        self.log.info('%s --> published %s' % (self.currentState, result.topic))
        
        #time.sleep(5)       
        self.taskStatus = 'active' 
        self.previousState = 'steadyState'       
        self.update_status()

        
        result = self.buildMessage()
        
        if result != {}:
            response = self.evaluateRisks.send(self.SIEA_Data)

            if response.status_code!=200:
                self.log.error("state %s: received http response status_code --> %s" % (self.currentState, response.status_code))
#                self.log.error("state %s: received http response text --> %s" % (self.currentState, response.text))
                self.taskStatus = 'RiskAssessment -> http server error'
                self.nextState = 'steadyState'
                return

        else:
            self.taskStatus = 'RiskAssessment -> build message failed' 
            self.nextState = 'steadyState'
            return 
            
        jobid = None
        responseDict = json.loads(response.text)
        #print('test: %s' % responseDict)
        if 'jobid' in responseDict:
            self.jobid = responseDict['jobid']
            self.nextState = 'transientState2'
            return

        else:
            self.log.warning('RiskAssessment returned %s' % (response.status_code))
#            self.log.warning('RiskAssessment returned %s: %s' % (response.status_code, response.text))
            self.taskStatus = 'RiskAssessment -> jobidMissing'
            self.nextState = 'steadyState'
            return
            
        self.log.warning('state %s: we should not be here!' % (self.currentState))
        self.taskStatus = 'transientState1Error'
        self.nextState = 'steadyState'
        return

 
    def transientState2(self):
        self.currentState = 'transientState2'
        self.printstate()
        self.log.info("state %s: Checking progress of Decision Support tool" % (self.currentState))
        #print('machine changed to state %s' % (self.currentState))
        
        pMessage = self.producer.send('SystemStatus', value = bytearray('System in state %s' % self.currentState, "utf8"), partition=0)
        result = pMessage.get(timeout=10)
        self.log.info('%s --> published %s' % (self.currentState, result.topic))
        
        #time.sleep(5)       
        self.taskStatus = 'active'    
        self.previousState = 'transientState1'    
        self.update_status()

        if self.jobid != None:
            status = self.check_status(self.jobid)
            self.log.info("state %s: received task status --> %s" % (self.currentState, status))
            if status != 'FINISHED':
                self.taskStatus = 'RiskAssessment -> returned %s' % status
                self.nextState = 'steadyState'
                return
            else:
                self.taskStatus = 'RiskAssessment -> finalized'
                self.nextState = 'steadyState'
                return

        else:
            self.log.warning('RiskAssessment returned %s: %s' % (response.status_code, response.text))
            self.taskStatus = 'RiskAssessment -> jobidMissing'
            self.nextState = 'steadyState'
            return
            
        self.log.warning('state %s: we should not be here!' % (self.currentState))
        self.taskStatus = 'transientState2Error'
        self.nextState = 'steadyState'
        return
        
    def check_status(self, jobid):
        status = 'UNDEFINED!'
        self.log.info('state %s: entered check_status and waiting for 5secs' % (self.currentState))
        time.sleep(5)
        for rounds in range(50):
            try:
                status = self.jobStatus.send(jobid)
                if status != None:
                    statusDict = json.loads(status.text)
                    if 'status' in statusDict:
                        status = statusDict['status']
                        if status != 'FINISHED' and status != 'FAILED':
                            time.sleep(1)
                        else:
                            break
            except Exception as ex:
                self.log.warning('state %s: GET query was unsuccessful --> %s' % (self.currentState, ex))
                        
        return(status)


    def transientStateADI(self):
        self.currentState = 'transientStateADI'
        self.printstate()
        self.log.info("state %s: pushing express message to the Audible Data Infrastructure" % (self.currentState))
        #print('machine changed to state %s' % (self.currentState))
        
        pMessage = self.producer.send('SystemStatus', value = bytearray('System in state %s' % self.currentState, "utf8"), partition=0)
        result = pMessage.get(timeout=10)
        self.log.info('%s --> published %s' % (self.currentState, result.topic))
        
        #time.sleep(5)       
        self.taskStatus = 'active'        
        self.previousState = 'steadyState'
        self.update_status()
        
      
        
        result = self.buildMessage()
        
        if result != {}:
            self.log.info("starting to build token")
            #print('1')
            token = JWT.token(self.SIEA_UserId, self.SIEA_PrivateKey)
            create_transaction = Transaction.make_create_transaction(self.SIEA_ContextId, self.SIEA_Data, self.SIEA_MetaData, self.SIEA_UserId, self.SIEA_PublicKey)
            signed_create_transaction = Transaction.sign_transaction(create_transaction, self.SIEA_PrivateKey)
               
            #self.log.info(json.dumps(signed_create_transaction, sort_keys=True))
            self.log.info("prior api put transaction")
            response = self.api.put_transaction(signed_create_transaction, token)
            #print('2')
            self.log.info("past api put transaction")        
            if "error" in response:
                self.log.error('error: %s / details: %s' % (response['error'], response.get('details', 'No details')))
                self.taskStatus = 'ADI -> transaction failed'
            else:
                self.log.info("TransactionId: %s" % response)
                self.taskStatus = 'finalized'
                #print('3')
                #pMessage = self.producer.send('sieaData4ADI', value = bytearray(self.SIEA_Data, "utf8"), partition=0)
                #result = pMessage.get(timeout=10)
                #self.log.info('%s --> published %s' % (self.currentState, result.topic))
        else:
            self.log.error("ADI -> Build message failed")
            self.taskStatus = 'ADI -> build message failed'   
        
        self.previousState = 'transientStateADI'   
        self.update_status()
        self.nextState = 'steadyState'          

   
    def resetRiskAssessment(self):       
        self.currentState = 'resetRiskAssessment'
        self.printstate()
        self.log.info('state %s: entered resetRiskAssessment' % self.currentState)
        
        self.taskStatus = 'active'        
        self.previousState = 'steadyState'
        self.update_status()
        
        response = {}
        response = self.reset.send()

        if 'status_code' not in response:
            self.log.error("state %s: no http response received" % (self.currentState))
            self.taskStatus = 'RiskAssessment -> connectivity error'
            self.nextState = 'steadyState'
            return
            
        if response.status_code!=200:
            self.log.error("state %s: received http response --> %s" % (self.currentState, response.status_code))
            self.taskStatus = 'RiskAssessment -> http server error'
            self.nextState = 'steadyState'
            return
                 
        self.taskStatus = 'finalized'
        self.nextState = 'steadyState'
        return
                    
                
    def connectEngine(self, url):
        error = self.disposeEngine()
        try:    
            #self.log.info('%s: creating engine' % url)
            #self.log.info('creating engine')
            self.engine = alchemy.create_engine(url, echo=False)
            #self.log.info('%s: connecting engine' % url)
            #self.log.info('connecting engine')
            self.connection = self.engine.connect()
        except Exception as ex:
            error = True
            #self.log.warning('%s: connectEngine does not work: %s' % (url, ex)) 
            self.log.warning('connectEngine does not work: %s' % (ex)) 
            
        self.old_url = url
        return(error)
    
        
    def disposeEngine(self): 
        error = False
        try:
            if self.connection:
                #self.log.info('%s: closing connection' % self.old_url)
                #self.log.info('closing connection')
                self.connection.close()
                while not self.connection.closed:
                      #self.log.info('%s: connection still busy: waiting for closing...' % self.old_url)
                      self.log.info('connection still busy: waiting for closing...')
                      time.sleep(1)         
            else:
                #self.log.warning('%s: connection not defined' % self.old_url)
                self.log.warning('connection not defined')
            
            if self.engine:
                #self.log.info('%s: disposing engine' % self.old_url)
                #self.log.info('disposing engine')
                self.engine.dispose() 
            else:
                #self.log.warning('%s: engine not defined' % self.old_url)    
                self.log.warning('engine not defined')           
        except Exception as ex:
            error = True
            #self.log.warning('%s: disposeEngine does not work: %s' % (self.old_url, ex))
            self.log.warning('disposeEngine does not work: %s' % (ex))
        return(error)              
    

        
    def update_status(self):
    
        # select * from TaskDB.SIEA_TASK_STATUS where task_id='1-83256845-df06-49bd-b8d8-0129fa5b9707';
        # update TaskDB.SIEA_TASK_STATUS set task_status='assigned', name='siea1', update_time='2022-07-26 09:51:21', topic='DataManipulationDetected' where task_id='1-83256845-df06-49bd-b8d8-0129fa5b9707';
    
        error = self.connectEngine(self.url_taskDB) 
        if error:
            return
        
        cmd = "select * from %s.%s where %s=\'%s\';" % (self.dbName, self.sieaTableName, self.TASK_ID, self.sieaTaskId) 
        
        self.log.info('state %s: executing sql command -> %s' %(self.currentState, cmd))
        
        self.sieaData = None
        try:
            # Execute the _single_ SQL command
            self.sieaData = pd.read_sql(cmd, con=self.connection)
        except Exception as ex:
            self.log.warning('Exception: %s' % ex)
            self.log.warning('Problem detected when reading %s' % self.sieaTableName)
            return   
        
        # there should be only zero or one entry
        # two or more entries with the same taskId is an error
#        if len(self.sieaData) > 1:
#            self.log.error('%s table contains more than one entry %s' % (self.sieaTableName, self.sieaData))
#        else:
#            self.log.info('%s table contains %s' % (self.sieaTableName, self.sieaData))
            
        cmd = "update %s.%s set %s=\'%s\', %s=\'%s\', %s=\'%s\', %s=\'%s\', %s=\'%s\', %s=\'%s\', %s=\'%s\' \
        where %s=\'%s\';" % (self.dbName, self.sieaTableName, 
                             self.TASK_STATUS, self.taskStatus,
                             self.CURRENT_STATE, self.currentState,
                             self.PREVIOUS_STATE, self.previousState,
                             self.TASK_URGENCY, self.urgency,
                             self.SIEA_NAME, self.sieaName,
                             self.UPDATE_TIME, time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),
                             self.TOPIC, self.topic,
                             self.TASK_ID, self.sieaTaskId) 
        
        self.log.info('state %s: executing sql command -> %s' %(self.currentState, cmd))

        try:
            # SQL command will not return a value
            self.connection.execute(cmd)
        except Exception as ex:
            self.log.warning('Exception: %s' % ex)
            self.log.warning('Problem detected when executing %s' % self.sieaTableName)
            return   
        
        return
     
    
    def update_busy_flag(self):
        
        # select * from TaskDB.SIEA_BUSY_INDICATION;
        # update TaskDB.SIEA_BUSY_INDICATION set BUSY_FLAG='ON', name='siea1', update_time='2022-07-26 09:51:40' where idx=4;
        
        error = self.connectEngine(self.url_taskDB) 
        if error:
            return
        
        cmd = "select * from %s.%s;" % (self.dbName, self.sieaBusyTableName)
        
        self.log.info('state %s: executing sql command -> %s' %(self.currentState, cmd))
        
        self.busyData = None
        try:
            # Execute the _single_ SQL command
            self.busyData = pd.read_sql(cmd, con=self.connection)
        except Exception as ex:
            self.log.warning('Exception: %s' % ex)
            self.log.warning('Problem detected when reading %s' % self.sieaBusyTableName)
            return 
        
        #self.log.info('%s table contains %s' % (self.sieaBusyTableName, self.busyData)) 
        
        if len(self.busyData) == 0:
            return 
        
        lastRecord = self.busyData.index[-1]
        # get index
        lastIndex = self.busyData.loc[lastRecord,'idx']
        
        self.busyData.loc[lastRecord, self.UPDATE_TIME] = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
        self.busyData.loc[lastRecord, self.SIEA_NAME] = self.sieaName    
        self.busyData.loc[lastRecord, self.BUSY_FLAG] = self.sieaUniversalBusyFlag
        
        cmd = "update %s.%s set %s=\'%s\', %s=\'%s\', %s=\'%s\' \
        where idx=%s;" % (self.dbName, self.sieaBusyTableName, 
                              self.BUSY_FLAG, self.sieaUniversalBusyFlag,
                              self.SIEA_NAME, self.sieaName,
                              self.UPDATE_TIME, time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()),
                              lastIndex) 
        
        self.log.info('state %s: executing sql command -> %s' %(self.currentState, cmd))

        try:
            # SQL command will not return a value
            self.connection.execute(cmd)
            if self.sieaUniversalBusyFlag == 'ON':
                # slow down the SIEA to give the distributor time enough to 'see' the sieaUniversalBusyFlag = 'ON' flag
                time.sleep(2)
        except Exception as ex:
            self.log.warning('Exception: %s' % ex)
            self.log.warning('Problem detected when executing %s' % self.sieaTableName)
            return  
              
        return
    
    
    def buildMessage(self):
        
        self.SIEA_Data = {} 
        
        try:     
            self.SIEA_Data['type'] = self.compoundIndicator['type']
            if 'value' in self.compoundIndicator:
                self.SIEA_Data['value'] = self.compoundIndicator['value']
            self.SIEA_Data['severity'] = self.compoundIndicator['severity']
            self.SIEA_Data['timestamp'] = self.compoundIndicator['timestamp']
            if 'subject' in self.compoundIndicator:
                self.SIEA_Data['subject'] = self.compoundIndicator['subject']
            
            source = self.compoundIndicator['source']
            self.SIEA_Data['source'] = source           
    
            supplementaryDetails = {}  
            supplementaryDetails = self.compoundIndicator['supplementary-details']
            supplementaryDetails['SieaTaskId'] = self.compoundIndicator['SieaTaskId']
            supplementaryDetails['topic'] = self.compoundIndicator['topic']
            supplementaryDetails['serviceLevel'] = self.compoundIndicator['serviceLevel']     
            supplementaryDetailsString = json.dumps(supplementaryDetails)
            #supplementaryDetailsString = supplementaryDetailsString.replace('"', '')      
            #supplementaryDetailsString = supplementaryDetailsString.replace('{', '')  
            #supplementaryDetailsString = supplementaryDetailsString.replace('}', '')  
            self.SIEA_Data['supplementary-details'] = supplementaryDetailsString
                
            if 'express' in self.topic.lower():
                snippet = 'express_'
            else:
                snippet = ''
                    
            if 'nad' in source.lower():
                self.SIEA_MetaData = {"follow-up-actions": "Check the operation of the DuT (i.e.: the subject)" }
                if 'nad_robot_%sstatistics' % snippet in self.compoundIndicator:
                    self.SIEA_Data['message-count'] = json.dumps(self.compoundIndicator['nad_robot_%sstatistics' % snippet])
                elif 'nad_robot_%sobservation' % snippet in self.compoundIndicator:
                    self.SIEA_Data['message-count'] = json.dumps(self.compoundIndicator['nad_robot_%sobservation' % snippet])
                elif 'nad_robot_%sraw_observation' % snippet in self.compoundIndicator:
                    self.SIEA_Data['message-count'] = json.dumps(self.compoundIndicator['nad_robot_%sraw_observation' % snippet])
                elif 'nad_robot_%serror_observation' % snippet in self.compoundIndicator:
                    self.SIEA_Data['message-count'] = json.dumps(self.compoundIndicator['nad_robot_%serror_observation' % snippet])
    
                else:
                    self.log.error('nothing to fill-in for NAD message-count')
                    self.log.error(json.dumps(self.compoundIndicator))
                    
                    
            elif 'rad' in source.lower():
                self.SIEA_MetaData = {"follow-up-actions": "Check the operation of the DuT (i.e.: the subject)" }
                if 'rad_robot_%sstatistics' % snippet in self.compoundIndicator:
                    self.SIEA_Data['message-count'] = json.dumps(self.compoundIndicator['rad_robot_%sstatistics' % snippet])
                else:
                    self.log.error('nothing to fill-in for RAD message-count')   
                    
                    
            elif 'atc' in source.lower():
                self.SIEA_MetaData = {"follow-up-actions": "Check the network traffic at the tapping point"}
                if 'atc_net_%sstatistics' % snippet in self.compoundIndicator:
                    self.SIEA_Data['message-count'] = json.dumps(self.compoundIndicator['atc_net_%sstatistics' % snippet])        
                else:
                    self.log.error('nothing to fill-in for ATC message-count')    
            
            elif 'eng' in source.lower():
                self.SIEA_MetaData = {"follow-up-actions": "Check the network traffic at the tapping point"}
                if 'eng_net_%sstatistics' % snippet in self.compoundIndicator:
                    self.SIEA_Data['message-count'] = json.dumps(self.compoundIndicator['eng_net_%sstatistics' % snippet])        
                else:
                    self.log.error('nothing to fill-in for ENG message-count')    

            elif 'snort' in source.lower():
                self.SIEA_MetaData = {"follow-up-actions": "Check the network traffic at the tapping point"}
                if 'snort_net_%sstatistics' % snippet in self.compoundIndicator:
                    self.SIEA_Data['message-count'] = json.dumps(
                        self.compoundIndicator['snort_net_%sstatistics' % snippet])
                else:
                    self.log.error('nothing to fill-in for snort message-count')


            elif 'i4ri' in source.lower():
                self.SIEA_MetaData = {"follow-up-actions": "Check the operation of the DuT (i.e.: the subject)" }
                if 'i4ri_robot_%sstatistics' % snippet in self.compoundIndicator:
                    self.SIEA_Data['message-count'] = json.dumps(self.compoundIndicator['i4ri_robot_%sstatistics' % snippet])
                else:
                    self.log.error('nothing to fill-in for I4RI message-count')        


            else:
                self.log.error('unknown source detected !')
        
        except Exception as ex:
            self.log.error('state: %s --> build message unsuccessful ' % self.currentState)
            
        return(self.SIEA_Data)
    
