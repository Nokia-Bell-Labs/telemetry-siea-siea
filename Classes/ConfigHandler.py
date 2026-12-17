# Copyright 2026 Nokia
# Licensed under the BSD 3-Clause License.
# SPDX-License-Identifier: BSD-3-Clause

'''
@author: Joerg.Abendroth
@author: norbert.goetze
'''



import logging
import pandas as pd


'''
----------------
GET PROFILE DATA
----------------
reads controller config file and provides DataFrame with config data
----------------
'''

class ConfigHandler():
    
    def __init__(self):
        
        # Timers
        self.configTimer             =   'configTimer'        
        self.tz                      =   'tz'
        self.notes                   =   'notes'
        
        #self.sieaName                =   'sieaName'
        
        # Controller Table Access
        self.account                 =   'account'
        self.PW                      =   'PW'
        self.hostName                =   'hostName'
        self.hostPort                =   'hostPort'
        self.databaseName            =   'databaseName'
        self.sieaTableName           =   'sieaTableName'
        self.sieaBusyTableName       =   'sieaBusyTableName'
        
        #RESTful Interface
        self.evaluateRisks_url       =   'evaluateRisks_url'
        self.jobStatus_url           =   'jobStatus_url'
        self.reset_url               =   'reset_url'
        self.api_url                 =   'api_url'
  
        self.content_type            =   'content_type'
        self.http_proxy              =   'http_proxy'
        self.restTimeout             =   'restTimeout'
        
        #Kafka Consumer
        self.cTopics                 =   'cTopics'
        self.cServers                =   'cServers'
        self.cClient_id              =   'cClient_id'
        self.cAuto_offset_reset      =   'cAuto_offset_reset'
        self.cEnable_auto_commit     =   'cEnable_auto_commit'
        
        #Kafka Producer
        # self.pTopics                 =   'pTopics'
        self.pServers                =   'pServers'
        self.pClient_id              =   'pClient_id'
        self.pAuto_offset_reset      =   'pAuto_offset_reset'
        self.pEnable_auto_commit     =   'pEnable_auto_commit'
        
        
        self.myDict = {
                self.configTimer: None,

                self.tz: None,
                
                self.notes: None,
                #self.sieaName: None,
                
                self.account: None,
                self.PW: None,
                self.hostName: None,
                self.hostPort: None,
                self.databaseName: None,
                self.sieaTableName: None,
                self.sieaBusyTableName: None,

                self.evaluateRisks_url: None,
                self.jobStatus_url: None,
                self.reset_url:None,
                self.api_url:None,
  
                self.content_type: None,
                self.http_proxy: None,
                self.restTimeout: None,

                self.cTopics: None,
                self.cServers: None,
                self.cClient_id: None,
                self.cAuto_offset_reset: None,
                self.cEnable_auto_commit: None,
                
                # self.pTopics: None,
                self.pServers: None,
                self.pClient_id: None,
                self.pAuto_offset_reset: None,
                self.pEnable_auto_commit: None,
                      
                }
       
        


    def get_config_data(self, con, configuration_data):
        if con == None: 
            configuration_file = configuration_data
            try:  
                configData = pd.read_csv(configuration_file,sep='\t',comment='#',header=None,names=['pName','pValue'])
                #print(configData)
            except:
                return None
        else:         
            try:
                configuration_table = configuration_data
                configData = pd.read_sql('select * from '+ configuration_table + ';', con=con) 
            except:
                return None
            
        configData = configData.applymap(lambda x : str.strip(x) if isinstance(x,str) else x)    
            
        return (configData.dropna())
    
    
    def get_config_field(self, parameterTable, field, first=True, wholestring=False):
        s = parameterTable[parameterTable.pName==field].pValue
        parameterValue = []
        for r in s:
            if not wholestring:
                vals = r.split()
                parameterValue.append(vals)
            else:
                parameterValue.append(r)
        
        if first and len(parameterValue) > 0:
            parameterValue = parameterValue[0]
            
        return parameterValue
   

