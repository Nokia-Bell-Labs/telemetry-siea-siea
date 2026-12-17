# Copyright 2026 Nokia
# Licensed under the BSD 3-Clause License.
# SPDX-License-Identifier: BSD-3-Clause

'''
@author: Joerg.Abendroth
@author: norbert.goetze
'''

import time
import threading
import logging


class Timer(threading.Thread):
    
    def __init__(self, name, seconds, method):
        threading.Thread.__init__(self)
        self.name = name
        self.seconds = seconds
        self.method = method
        self.daemon = True  # OK for main to exit even if instance is still running               
        self.state = threading.Condition() 
        
    def __str__(self): 
        return self.name  
    
    def run(self):               
        while True:            
            with self.state:
                logging.info("%s primed" % self.name)          
                self.state.wait() # block until notified / wait releases the lock
                time.sleep(self.seconds)               
                logging.info("%s expired" % self.name)
                self.helper = Helper(self.name, self.method)
                self.helper.start()
                
            
    def startTicking(self):
        with self.state:
            logging.info("countdown started for %s" % self.name)
            self.state.notify()
            
 
class Helper(threading.Thread):
    
    def __init__(self, name, method):
        threading.Thread.__init__(self)
        self.method = method
        self.name = "helper4%s" % name
    
    def run(self):               
        self.method(msg='%s EXPIRED' % self.name)         

        
            

        