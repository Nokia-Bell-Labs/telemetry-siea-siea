# Copyright 2026 Nokia
# Licensed under the BSD 3-Clause License.
# SPDX-License-Identifier: BSD-3-Clause

'''
@author: Joerg.Abendroth
@author: norbert.goetze
'''

import logging, os
from argparse import ArgumentParser


def get_options():
    parser = ArgumentParser(description='SIEA for FogProtect')
    parser.add_argument('--log', default='')
    parser.add_argument('--trace', default='INFO')
    parser.add_argument('--cfg', default='')
    parser.add_argument('--timer', default=25)    
    parser.add_argument('--name', default='SIEA')

    return parser.parse_args()


def prepare_logging(options):
    log_options = { 'CRITICAL': logging.CRITICAL, 'ERROR': logging.ERROR, 'WARNING': logging.WARNING,
        'INFO': logging.INFO, 'DEBUG': logging.DEBUG }
    logformat = '%(asctime)s %(levelname)s: %(message)s'

    if len(options.log) == 0:
        logging.basicConfig(format=logformat, filemode='w', level=log_options[options.trace])
    else:
        if os.path.isdir(options.log):
            logfile = options.log + '/' + os.uname()[1] + '_' + str(os.getpid()) + '.log'
            logging.basicConfig(format=logformat, filemode='w', level=log_options[options.trace], filename=logfile)
        else:
            logging.basicConfig(format=logformat, filemode='w', level=log_options[options.trace], filename=options.log)
    return logging
