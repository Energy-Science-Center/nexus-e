import numpy as np

class ChangeResolution:
    def __init__(self, numperiods, tpResolution):
        self.tpResolution = tpResolution
        self.numperiods = numperiods
        self.hours = range(0, self.numperiods)
        self.alldays = [self.hours[i:i + 24] for i in range(0, len(self.hours), 24)]
        self.alldays_day = range(0, int(len(self.alldays)))
        self.usedays = self.alldays[::tpResolution]
        self.usedays_day = self.alldays_day[::tpResolution]
        self.usehours = [item for sublist in self.usedays for item in sublist]
        self.usehoursconsec = range(0,len(self.usehours))
        self.usedaysconsec = range(0,len(self.usedays_day))
        self.mappingdict = dict(zip(self.usehours, self.usehoursconsec))
        self.mappingdict_days = dict(zip(self.usedays_day, self.usedaysconsec))
        self.revmapping = dict(zip(self.usehoursconsec, self.usehours))

    def _get_scalar(self, val):
        """
        Robustly extracts a single float from a value that could be a scalar,
        a sequence (list, tuple, numpy array), or None.
        """
        # 1. Handle None values
        if val is None:
            return 0.0
        # 2. Handle sequence-like objects
        if isinstance(val, (list, tuple, np.ndarray)):
            # If the sequence is empty, return 0.
            if len(val) == 0:
                return 0.0
            # Otherwise, take the first element.
            return float(val[0])
        # 3. If not a sequence, try to cast it directly.
        try:
            return float(val)
        except (ValueError, TypeError):
            return 0.0 # Return 0 if casting fails for any reason.

    def remap_hours_dict(self, d):
        for k1, _ in list(d.items()):
            if k1 not in self.mappingdict:
                del d[k1]
            else:
                d[self.mappingdict[k1]] = d.pop(k1)

    def remap_days_dict(self, d):
        for k1, _ in list(d.items()):
            if k1 not in self.mappingdict_days:
                del d[k1]
            else:
                d[self.mappingdict_days[k1]] = d.pop(k1)

    def remap_hours_dict_in_dict(self, d):
        for _, v1 in list(d.items()):
            self.remap_hours_dict(v1)
    
    def remap_days_dict_in_dict(self, d):
        for _, v1 in list(d.items()):
            self.remap_days_dict(v1)

    def new_timeperiods(self):
        return len(self.usehours)

    def new_days(self):
        return len(self.usedays)

    '''
    Expands an array by repeating the value from a simulated hour to the
    corresponding hour in the non-simulated days.
    '''
    def expand_array(self, arr):
        result = np.zeros(self.numperiods)
        for hour_consecutive in self.usehoursconsec:
            actual_hour = self.revmapping[hour_consecutive]
            # Sanitize the value right before using it.
            value_to_expand = self._get_scalar(arr[hour_consecutive])
            for i in range(self.tpResolution):
                outindex = actual_hour + i * 24
                if outindex < self.numperiods:
                    result[outindex] = value_to_expand
        return result

    '''
    Expands a state of charge array by performing an exact preservation of balance for storages.
    '''
    def expand_soc_array(self, arr):
        # Use _get_scalar for robustness when reading values
        deltas = np.zeros(self.new_timeperiods())
        for i in range(self.new_timeperiods()):
            if i > 0:
                deltas[i] = self._get_scalar(arr[i]) - self._get_scalar(arr[i - 1])

        expdeltas = self.expand_array(deltas) / self.tpResolution

        result = np.zeros(self.numperiods)
        result[0] = self._get_scalar(arr[0])
        for i in range(1, self.numperiods):
            result[i] = result[i - 1] + expdeltas[i]

        return result