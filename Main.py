# Copyright 2026 Nokia
# Licensed under the BSD 3-Clause License.
# SPDX-License-Identifier: BSD-3-Clause

'''
@author: Joerg.Abendroth
@author: norbert.goetze
'''

from Classes.SieaService import States
from Classes.ConfigHandler import ConfigHandler

import time
import datetime

import sys
import pandas as pd
import numpy as np


from Utils.CommandLine import get_options




def main():
    
    options = get_options()
   
    options_str = ['%20s: %s' % ('--' + key, value) for key, value in options.__dict__.items()]
    print('Options:\n%s' % '\n'.join(options_str))
    
    state = States(options)
    
    print('printOptions = %s' % np.get_printoptions())
    print('numpy version = %s' % np.__version__)
    print('pandas version = %s' % pd.__version__)
    
    state.printMessage('Main Loop: printouts are activated!')
    time.sleep(30) 
    
    try:
        error = True
        while error:
            error = state.readConfig()
            if error:
                time.sleep(10)
        error = True
        while error: 
            error = state.connect2DB()
            if error:
                time.sleep(10)
        state.steadyState()
        newState = state.nextState
        while True:
            state.stateDict[newState]()
            newState = state.nextState
            time.sleep(0.1)
           
 
    except Exception as ex:
        print('Main Loop Exception: %s' % ex)
        state.printMessage('Main Loop Exception: %s' % ex)
            
            

if __name__ == '__main__':
    main()